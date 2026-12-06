# Daily field index counts

`daily-field-index-count.sh` records the number of distinct stored events with a given indexed field, grouped by the event day in the shard row. Use a field present on every event if you need a total for the table. The field name is case-sensitive.

## Running the job

Create a dedicated results table once (for example, `createtable shardFieldCounts` in the Accumulo shell). Restrict its readers to users authorized to see the aggregate across the service account's visibility labels. The job writes counts with empty column visibility. Give the service account read access to shard data and tablet metadata, its intended visibility authorizations, and read/write access to the results table. The Hadoop identity needs read access to the warehouse RFiles and write access to its HDFS work directory.

From a deployed ingest installation with its job cache loaded, run the launcher with the local Accumulo client properties file, source table, field name, result table, HDFS work directory and reducer count. For example, this service-account crontab entry runs daily at 02:00 UTC on a host supporting `CRON_TZ`:

```cron
CRON_TZ=UTC
0 2 * * * /opt/datawave/ingest/bin/ingest/daily-field-index-count.sh -Dmapreduce.job.queuename=batch /etc/datawave/count-client.properties shard EVENT_ID shardFieldCounts /datawave/work/field-counts 64
```

Set the paths, queue, field and parallelism for your installation. By default each map handles one nonempty tablet. On a table with many small tablets, set `-Dmapreduce.input.lineinputformat.linespermap=8` before the positional arguments to process eight tablets per map. The work directory holds a temporary manifest and reducer subtotals. The mapper reads only the requested FI family and the shuffle groups entries by shard, datatype and UID, so multiple values and versions count once per event.

## Comparing observations

The row is `sourceTable\0field\0observationDay` (actual NUL separators, UTC start day in `yyyyMMdd`). Each `count:eventDay` cell holds a decimal 64-bit count. A single conditional mutation publishes all cells together with `status:complete = 1`. The first successful observation for a source, field and day wins. Retrying an already published day skips the job.

For example, use the following Accumulo shell command for one field and observation day:

```text
scan -t shardFieldCounts -r shard\x00EVENT_ID\x0020261205
```

Compare the same event day across two completed rows. If the earlier count is 1,250 and the later count is 1,100, the net decrease is 150. A missing event day in a completed row means zero. A missing observation row means the job has yet to publish a count for that day.

## What the count measures

The driver streams tablet extents and active file references from Accumulo metadata. Each worker merges its tablet's RFiles directly from the filesystem, bounded to that tablet's rows, and applies delete markers and visibility checks. This measures data persisted to RFiles. In-memory writes enter the count after a flush, and TTL-expired entries can remain counted until compaction removes them. Keep the service account's authorizations stable when comparing dates.

Metadata is collected across the table over time. Concurrent ingest, corrections and explicit deletions can all affect the difference between daily observations. Shared storage bandwidth and YARN capacity still matter. If compaction and garbage collection remove a planned file before a worker opens it, the job can fail. Rerun that day to build a fresh manifest. Failed attempts publish no partial counts.
