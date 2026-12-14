#!/bin/bash
# Hadoop generic options may precede the four positional job arguments.
if [[ $# -lt 4 ]]; then
    echo "Usage: $0 [Hadoop options] <shard table> <indexed field> <counts table> <reducers> [--visibility <expression>] [--shard-date-range <yyyyMMdd> <yyyyMMdd>] [--accumulo-fallback] [--compare-age-off <old.properties|off> <new.properties|off> <ISO instant>]" >&2
    exit 2
fi

this_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
. "$this_dir/ingest-libs.sh" || exit 1
. "$this_dir/job-cache-env.sh" || exit 1

# Use the same preloaded dependency jars as the ingest jobs.
IFS=, read -r -a dependencies <<< "$DISTRIBUTED_CACHE_JARS"
jars=()
for dependency in "${dependencies[@]}"; do
    if [[ $dependency == *.jar ]]; then
        jars+=("${INGEST_HDFS_NAME_NODE}${JOB_CACHE_DIR}/${dependency##*/}")
    fi
done
libjars=$(IFS=,; echo "${jars[*]}")
bulk_output=$BASE_WORK_DIR
if [[ $bulk_output == /* ]]; then
    bulk_output="${WAREHOUSE_HDFS_NAME_NODE%/}$bulk_output"
fi
export HADOOP_CLASSPATH=$CLASSPATH
export PASSWORD
exec "$INGEST_HADOOP_HOME/bin/hadoop" jar "$DATAWAVE_INGEST_CORE_JAR" \
    datawave.ingest.mapreduce.job.count.FieldIndexCountJob -libjars "$libjars" \
    "-Ddatawave.field.count.bulkOutput=$bulk_output" "$@" \
    -i "$WAREHOUSE_INSTANCE_NAME" -zk "$WAREHOUSE_ZOOKEEPERS" -u "$USERNAME" -p env:PASSWORD
