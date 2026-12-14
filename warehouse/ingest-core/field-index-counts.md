# Daily field index counts

`daily-field-index-count.sh` records the number of distinct persisted events with a scan-visible entry for a given indexed field, grouped by the event day in the shard row. Use a field present on every event if you need a total for the table. The field name is case-sensitive.

## Running the job

Create a dedicated results table once (for example, `createtable shardFieldCounts` in the Accumulo shell). Restrict its readers to users authorized to see the aggregate across the service account's visibility labels. Give the service account read access to shard data and tablet metadata, its intended visibility authorizations, and read access to the results table so the driver can skip imported observations. The bulk loader needs permission to import into the results table. Restrict the HDFS output directory to the job, the loader, and users authorized to read the counts. Map workers read Accumulo metadata with the ingest account and open RFiles and age-off rule files with the Hadoop credentials supplied by the cluster. On secure installations that need delegation tokens for additional HDFS nameservices, list their URIs in the standard Hadoop setting `mapreduce.job.hdfs-servers`.

From a deployed ingest installation with its job cache loaded, run the launcher with the source table, field name, result table and reducer count. The launcher gets `WAREHOUSE_INSTANCE_NAME`, `WAREHOUSE_ZOOKEEPERS`, `USERNAME`, and `PASSWORD` from the ingest environment. For example, this service-account crontab entry runs daily at 02:00 UTC on a host supporting `CRON_TZ`:

```cron
CRON_TZ=UTC
0 2 * * * /opt/datawave/ingest/bin/ingest/daily-field-index-count.sh -Dmapreduce.job.queuename=batch shard EVENT_ID shardFieldCounts 64
```

Use `--visibility` to apply one Accumulo column visibility to every output cell, including counts, age-off policy metadata, and the completion marker. Quote expressions for the shell. For example, the following run requires both the `ANALYST` and `COUNTS` authorizations to read its results.

```sh
daily-field-index-count.sh shard EVENT_ID shardFieldCounts 64 --visibility 'ANALYST&COUNTS'
```

Omitting the option uses empty visibility. Source scans continue to use the job account’s authorizations. That account must also satisfy the output expression so the driver can recognize an imported observation on retry. An observation already queued or imported keeps its original visibility. Changing the option on a rerun does not relabel existing data.

The driver distributes tablet row boundaries through Hadoop input splits. By default each mapper handles up to 32 tablet ranges, assigned round-robin. For 3,200 tablets this gives 100 mappers, with ranges 1, 101, 201 and so on assigned to the first mapper. This spreads neighboring shards of a busy day across tasks. The running task reports its current row range and RFile count. Set `-Dmapreduce.input.lineinputformat.linespermap=8` before the positional arguments to use smaller batches. An explicit Hadoop site setting also takes precedence over the default. Existing launcher commands may still supply the old work path before the reducer count. The job ignores that path.

The last positional argument sets the number of reducers. Hadoop distributes consecutive shard numbers for each day round-robin across the reducers. For example, 64 consecutive shards on one day use all 16 reducers, four shards per reducer. Each shard stays together, and grouping by the full shard, datatype and UID counts multiple field values and versions once per event. Useful single-day parallelism is bounded by the number of shards with matching entries. One unusually busy shard still runs on one reducer.

## Bulk loading the result

Each reducer writes its subtotals to a Hadoop task output file. At job commit, the committer sums one committed file per reducer and writes a single sorted Accumulo RFile containing the daily counts, policy metadata (when applicable), and the completion cell. Even an empty observation produces an RFile with the completion cell.

The launcher uses `BASE_WORK_DIR` on `WAREHOUSE_HDFS_NAME_NODE`, where DataWave’s map-file bulk loader normally watches for work. A successful job hands off this layout. The driver logs the qualified bundle path.

```text
field-count-<observation hash>/
  job.paths
  job.complete
  mapFiles/<counts table>/counts.rf
  mapFiles/<counts table>/accumulo-bulk-loadplan.json
```

The loader claims `job.complete`, imports the RFile, and cleans up the bundle. The load plan identifies the observation row for V2 imports. The empty `job.paths` tells the loader there are no ingest input files to move. MapReduce success means the file is ready for import. Counts become visible when the import succeeds.

To retain files for a separate import, pass `-Ddatawave.field.count.bulkOutput=hdfs://warehouse/path/to/count-output` before the positional arguments and choose a directory outside the loader’s watched paths. For a manual import, wait for `job.complete`, substitute the bundle path printed by the driver, and run this in the Accumulo shell. The final `false` preserves the observation timestamp stored in the RFile. [Accumulo shell command](https://github.com/apache/accumulo/blob/rel/2.1.6/shell/src/main/java/org/apache/accumulo/shell/commands/ImportDirectoryCommand.java)

```text
importdirectory -t shardFieldCounts <bundle>/mapFiles/shardFieldCounts false
```

After a successful manual import, the bundle directory can be removed. For automated import, a separate DataWave loader can watch that base with the job directory pattern `field-count-*`. Use the same base on the destination filesystem for all producers and loaders of a given observation so retries share its reservation until import completes. The driver releases the reservation if submission fails before the input format finishes planning the splits or if the split count exceeds the configured map limit. If submission may have reached the cluster, the driver keeps the reservation and logs the job ID and bundle path. A driver that exits abruptly can also leave a reservation. Confirm that neither a job nor a loader owns the bundle before removing it and retrying.

## Limiting the shard dates

By default the job scans all shard days. Use `--shard-date-range START END` to scan the shard days from START through END, inclusive. Supply both dates in `yyyyMMdd` format. For a single day, use the same date twice. This example scans December 1 through December 7.

```sh
daily-field-index-count.sh shard EVENT_ID shardFieldCounts 64 \
    --shard-date-range 20261201 20261207
```

The driver selects tablets that overlap the requested range and the mappers seek within those bounds. Retries use the same bounds. You can combine this option with `--compare-age-off`.

## Comparing observations

The row is `sourceTable\0field\0observationDay` (actual NUL separators, UTC start day in `yyyyMMdd`). A bounded scan appends `\0range\0START\0END` to this row, before any age-off comparison suffix. Each `count:eventDay` cell holds a decimal 64-bit count. The RFile contains all cells for the observation, including `status:complete = 1`. Retrying the same range on the same observation day skips an imported row or a bundle already queued for loading. A concurrent submission for an observation still being generated reports the reserved directory. Rows published by earlier versions retain their original counts. To verify a corrected count for the same day, use a separate results table.

For example, use the following Accumulo shell command for one field and observation day:

```text
scan -t shardFieldCounts -r shard\x00EVENT_ID\x0020261205
```

For the December 1 through 7 example, a run started on December 9 UTC publishes this row.

```text
scan -t shardFieldCounts -r shard\x00EVENT_ID\x0020261209\x00range\x0020261201\x0020261207
```

Compare the same event day across two completed rows that cover that event day. If the earlier count is 1,250 and the later count is 1,100, the net decrease is 150. A missing event day within the scanned range of a completed row means zero. A missing observation row means a count for that day has yet to be imported.

## What the count measures

The driver reads tablet boundaries from Accumulo metadata. Immediately before scanning each assigned range, the mapper looks up the current tablet and its files. If tablets split or merge after submission, the mapper clips each scan to its assigned rows. It merges the RFiles directly from the filesystem and applies delete markers, visibility checks and the source table’s configured scan iterators in priority order. An event counts once if any persisted FI entry for the field survives scan-time age-off. An expired entry can still occupy disk space after it disappears from the count. For ranges read from RFiles, in-memory writes enter the count after a flush. Workers need the scan iterator classes on their classpath and read access to any referenced age-off rule files. DataWave’s configurable age-off filter and Accumulo’s AgeOffFilter use the job start time across mappers and retries unless the table sets an explicit evaluation time. Keep the service account's authorizations stable when comparing dates.

The observation spans the time when mappers scan the table. Concurrent ingest, corrections and explicit deletions can affect daily differences. If a planned RFile disappears before the mapper opens it, the mapper increments `TABLETS_WITH_MISSING_RFILES`, refreshes metadata for the unprocessed rows, and retries. It opens every file for a tablet before emitting events for that tablet. The default allows two metadata refreshes per missing tablet in a task attempt. Set `-Ddatawave.field.count.missingFileRetries=N` before the positional arguments to change the limit. By default a missing file on the last try fails the task attempt. Hadoop applies its configured task retry policy, and makes the RFile available only when the whole job succeeds.

## Scanning Accumulo after missing-file retries

Append `--accumulo-fallback` to allow a live scan when a tablet still has a missing RFile after the last file-open attempt. This example allows one metadata refresh and RFile retry before using Accumulo.

```sh
daily-field-index-count.sh -Ddatawave.field.count.missingFileRetries=1 \
    shard EVENT_ID shardFieldCounts 64 \
    --shard-date-range 20261201 20261207 --accumulo-fallback
```

With zero retries, the mapper tries the RFiles once before switching. It scans only the affected row range and field, using the job's authorizations and the table's live scan iterators. Live scans can see unflushed writes. Other ranges keep their RFile counts. The same event deduplication and age-off comparison apply to both paths. A failed fallback scan fails its task attempt, and the output committer hands off the file only after all ranges succeed.

The Hadoop counter `TABLETS_SCANNED_IN_ACCUMULO` reports how many ranges completed through a live scan. The submission host and map workers need access to Accumulo and any local files referenced by the client properties. Reducers and the job committer need filesystem access. The flag uses the same result row as an ordinary run, so rerunning an already published observation skips it.

## Testing an age-off change

Append `--compare-age-off OLD.properties NEW.properties AS_OF` to the daily command. Both policies evaluate the same scan-visible FI entries in one pass, with the same UTC evaluation instant, using DataWave's `ConfigurableAgeOffFilter` in the context of a full, user-initiated major compaction. Use the literal `off` in either policy position to keep all scan-visible entries on that side. The scan-time age-off evaluation uses the comparison instant for filters that support it.

Deploy the updated ingest distribution and refresh the ingest job cache so the workers receive the age-off jar. Each local Java properties file contains the iterator's options. For example, the old policy might contain:

```properties
ttl=365
ttlUnits=d
configurationFilePath=hdfs://warehouse/rules/v1/shard-ageoff.xml
```

A new properties file can use a different default TTL, a different XML ruleset, or both. Omit `configurationFilePath` for a default-TTL-only policy. The properties files are read by the launcher. Use versioned paths for the XML and any parent XML, readable by every worker. Keep those files immutable across runs using that version. The comparison ID includes the option values, XML paths and evaluation instant. Custom rule classes must be on the worker classpath.

```sh
daily-field-index-count.sh shard EVENT_ID shardFieldCounts 64 \
    --compare-age-off /etc/datawave/old.properties /etc/datawave/new.properties 2026-12-05T02:00:00Z
```

The job logs the comparison ID and appends `\0ageoff\0comparisonId` to the observation row. It contains the effective options in `policy:old` and `policy:new`, the evaluation time in `policy:asOf`, and the completion marker. The ordinary daily inventory has its own row. For a single event day, comparison cells could look like this:

| Column family | Event day | Count |
| --- | --- | ---: |
| count | 20251101 | 1,250 |
| oldRetained | 20251101 | 1,000 |
| newRetained | 20251101 | 975 |
| newlyExpired | 20251101 | 40 |
| newlyRetained | 20251101 | 15 |

Here, 40 events would lose their last surviving value for the selected field and 15 would gain one under the proposed rules, for a net decrease of 25. An event survives a policy when any visible FI entry for that field survives. Both policies apply to the RFiles that exist at job time. A longer simulated compaction TTL can recover an event in this comparison only when at least one of its FI entries is still visible under the table’s scan policy.
