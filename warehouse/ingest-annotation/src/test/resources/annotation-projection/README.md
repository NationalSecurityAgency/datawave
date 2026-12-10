# Annotation Projection Ingest Test Data

These tests reuse the [shared annotation examples](../../../../../../core/annotation-projection/README.md) and check the
parts already provided by Datawave ingest: Type normalization, input-file framing and annotation/source serialization.
The files in this directory contain ingest-specific configuration and expected Accumulo entries.

## Background

- See the [Annotation Projection README](../../../../../../core/annotation-projection/README.md) for an overview and
  process of projecting annotation data to Datawave fields.
- See the [Annotation Projection Test Data
  README](../../../../../../core/annotation-projection/src/test/resources/annotation-projection/README.md) for an
  explanation of how the Annotation Projection test data is structured.

## What the test class checks

`IngestAnnotationProjectionFixtureContractTest` performs four kinds of checks:

- **Normalization:** create the configured Datawave Type and compare its normalized term with a saved expected answer.
- **Reader framing:** run `SimpleAnnotationRecordReader` on temporary files containing one object, newline-delimited
  objects, adjacent objects, an array or a malformed root.
- **Persistence serialization:** compare the existing annotation/source serializers with saved keys, decoded protobuf
  values and entry counts.
- **Expected-answer consistency:** compare saved event/index terms with the shared field answers, including reversed
  normalized terms.

These tests exercise existing APIs and compare saved answers. Integrated tests of annotation preparation, field creation
and actual index writes are added with those implementations.

## Find the configuration and expected entries

| Location | Purpose |
| --- | --- |
| `expected/*-mutations.json` | Six independently authored sets of expected Accumulo entries and counts. |
| `configuration/independent-route-profile.json` | Field policies that enable each output destination separately, plus a field with all destinations disabled. |
| `raw/reader-malformed-root.json` | Input used to check reader initialization failure. |

Each expected entry names its table, row, column family, column qualifier, visibility, timestamp and value. The
serializer test compares every occurrence, including duplicate entries with the same key. Decoded protobuf messages are
compared by content so map serialization order does not affect equality.

Some files also contain event/index entries and expected handler counts for later integration tests. The current
persistence test compares annotation/source serializer output; a separate consistency test checks the saved event/index
terms against the field answers. Actual writer submission and handler counting need their own integration checks.
Metadata cleanup counts remain separate.

## Reading an event or index entry

An event entry stores the field name and original value in its column qualifier. A field-index entry stores the
normalized term in its qualifier. Their `value.kind` is `empty` because the Accumulo value has no payload; the field
value is already part of the key.

For the binary-label example, the event qualifier is `BINARY_CATEGORY.aSource.bAll.vLabel\u0000present`, and the
field-index qualifier is `present\u0000annotation\u00001.2.3`. The global forward-index row is `present`; the
reverse-index row is `tneserp`. Global index payloads contain protobuf UID lists.

## Cases that need later integration checks

The Unicode example expects eight serializer entries, including distinct segment payloads that share a complete key. The
current test checks those entries before submission. Tests against storage must establish that both payloads survive
scans and compaction.

The multiple-region indexed submission total remains pending an independently established answer using native
aggregation behavior. The independent-route example will also need execution tests that check both enabled destinations
and the absence of writes to disabled destinations.

Service tests can reuse the shared core examples and add checks for coordinated annotation/truthmark writes, final
identifiers, retries and updates. Shared normalization and index-entry construction are planned for both write paths.

## Run the shared and ingest checks

From the worktree root:

```sh
mvn -o -B -pl core/annotation,core/annotation-projection,warehouse/ingest-annotation -am test \
  -Dtest=AnnotationProjectorTest,AnnotationProjectionFixtureContractTest,IngestAnnotationProjectionFixtureContractTest,AnnotationUtilsSortSegmentsTest,SegmentValueCompatibilityTest,AnnotationHelperTest,SimpleAnnotationIngestHelperTest,SimpleAnnotationRecordReaderTest \
  -Dsurefire.failIfNoSpecifiedTests=false -DskipFormat -Dmaven.build.cache.enabled=false
```

## See also

See the [Annotation Projection test data README](../../../../../../core/annotation-projection/src/test/resources/annotation-projection/README.md) for model,
hash, formatting and extension cases.
