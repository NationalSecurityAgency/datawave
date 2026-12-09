# Daily field index counts

`daily-field-index-count.sh` records the number of distinct persisted events with a scan-visible entry for a given indexed field, grouped by the event day in the shard row. Use a field present on every event if you need a total for the table. The field name is case-sensitive.

## Running the job

Create a dedicated results table once (for example, `createtable shardFieldCounts` in the Accumulo shell). Restrict its readers to users authorized to see the aggregate across the service account's visibility labels. The job writes counts with empty column visibility. Give the service account read access to shard data and tablet metadata, its intended visibility authorizations, and read/write access to the results table. The Hadoop identity needs read access to the warehouse RFiles and write access to its HDFS work directory.

From a deployed ingest installation with its job cache loaded, run the launcher with the source table, field name, result table, HDFS work directory and reducer count. The launcher gets `WAREHOUSE_INSTANCE_NAME`, `WAREHOUSE_ZOOKEEPERS`, `USERNAME`, and `PASSWORD` from the ingest environment. For example, this service-account crontab entry runs daily at 02:00 UTC on a host supporting `CRON_TZ`:

```cron
CRON_TZ=UTC
0 2 * * * /opt/datawave/ingest/bin/ingest/daily-field-index-count.sh -Dmapreduce.job.queuename=batch shard EVENT_ID shardFieldCounts /datawave/work/field-counts 64
```

Set the paths, queue, field and parallelism for your installation. By default each mapper handles up to 32 nonempty tablets in sequence. For example, 3,200 nonempty tablets use 100 mappers on the first pass. The driver assigns consecutive manifest entries round-robin across those mappers. In that example, the first mapper receives entries 1, 101, 201 and so on. This spreads neighboring shards of a busy day across tasks. A single large tablet is still scanned by one mapper. The running map task reports its current row range and RFile count in its status. Set `-Dmapreduce.input.lineinputformat.linespermap=8` before the positional arguments to use smaller batches, or increase it to use fewer mappers. An explicit Hadoop site setting also takes precedence over the job default. The final positional argument controls reducers. The work directory holds a temporary manifest and reducer subtotals. The mapper reads only the requested FI family and the shuffle groups entries by shard, datatype and UID, so multiple values and versions count once per event.

## Limiting the shard dates

By default the job scans all shard days. Use `--shard-date-range START END` to scan the shard days from START through END, inclusive. Supply both dates in `yyyyMMdd` format. For a single day, use the same date twice. This example scans December 1 through December 7.

```sh
daily-field-index-count.sh shard EVENT_ID shardFieldCounts /datawave/work/field-counts 64 \
    --shard-date-range 20261201 20261207
```

The driver selects tablets that overlap the requested range and the mappers seek within those bounds. Retries use the same bounds. You can combine this option with `--compare-age-off`.

## Comparing observations

The row is `sourceTable\0field\0observationDay` (actual NUL separators, UTC start day in `yyyyMMdd`). A bounded scan appends `\0range\0START\0END` to this row, before any age-off comparison suffix. Each `count:eventDay` cell holds a decimal 64-bit count. A single conditional mutation publishes all cells together with `status:complete = 1`. The first successful observation for each row wins. Retrying the same range on the same observation day skips an already published row. Rows published by earlier versions retain their original counts. To verify a corrected count for the same day, use a separate results table.

For example, use the following Accumulo shell command for one field and observation day:

```text
scan -t shardFieldCounts -r shard\x00EVENT_ID\x0020261205
```

For the December 1 through 7 example, a run started on December 9 UTC publishes this row.

```text
scan -t shardFieldCounts -r shard\x00EVENT_ID\x0020261209\x00range\x0020261201\x0020261207
```

Compare the same event day across two completed rows that cover that event day. If the earlier count is 1,250 and the later count is 1,100, the net decrease is 150. A missing event day within the scanned range of a completed row means zero. A missing observation row means the job has yet to publish a count for that day.

## What the count measures

The driver streams tablet extents and active file references from Accumulo metadata. Each worker merges its tablet's RFiles directly from the filesystem, bounded to that tablet's rows, and applies delete markers, visibility checks and the source table’s configured scan iterators in priority order. An event counts once if any persisted FI entry for the field survives scan-time age-off. An expired entry can still occupy disk space after it disappears from the count. For ranges read from RFiles, in-memory writes enter the count after a flush. Workers need the scan iterator classes on their classpath and read access to any referenced age-off rule files. DataWave’s configurable age-off filter and Accumulo’s AgeOffFilter use the job start time across mappers and retries unless the table sets an explicit evaluation time. Keep the service account's authorizations stable when comparing dates.

Metadata is collected across the table over time. Concurrent ingest, corrections and explicit deletions can all affect the difference between daily observations. Shared storage bandwidth and YARN capacity still matter. If compaction and garbage collection remove a planned RFile before a worker opens it, the worker logs the path and increments the Hadoop counter `TABLETS_WITH_MISSING_RFILES` once for the affected tablet. It defers that entire tablet, including its delete markers. The driver keeps the completed subtotals, looks up current files for the deferred row ranges, and runs a follow-up job for those ranges. The default allows two follow-up jobs. Set `-Ddatawave.field.count.missingFileRetries=N` before the positional arguments to change this limit (`0` disables retries). By default, a missing file on the final pass fails the run before publication.

## Scanning Accumulo after missing-file retries

Append `--accumulo-fallback` to allow a live scan when a tablet still has a missing RFile on the final pass. This example allows one metadata refresh and RFile retry before using Accumulo.

```sh
daily-field-index-count.sh -Ddatawave.field.count.missingFileRetries=1 \
    shard EVENT_ID shardFieldCounts /datawave/work/field-counts 64 \
    --shard-date-range 20261201 20261207 --accumulo-fallback
```

With zero retries, the mapper tries the RFiles once before switching. It scans only the affected row range and field, using the job's authorizations and the table's live scan iterators. Live scans can see unflushed writes. Other ranges keep their RFile counts. The same event deduplication and age-off comparison apply to both paths. A failed fallback scan fails its task attempt, and the driver publishes only after all ranges succeed.

The Hadoop counter `TABLETS_SCANNED_IN_ACCUMULO` reports how many ranges completed through a live scan. The mapper needs network access to Accumulo and access to any local files referenced by the Accumulo client properties. The flag uses the same result row as an ordinary run, so rerunning an already published observation skips it.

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
daily-field-index-count.sh shard EVENT_ID shardFieldCounts /datawave/work/field-counts 64 \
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
