# Annotation projection

Annotation projection creates named Datawave fields from annotation content such as extracted text, labels and scores.
These fields can be indexed so users can search annotations and truthmarks using Datawave query. The shared code is
intended for warehouse ingest and the annotation service when writing annotation data to Accumulo.

## Processing stages

The complete workflow spans this module and its ingest and service integrations. This commit provides shared test
inputs, expected answers and checks against existing annotation APIs. Later changes will complete the workflow below.

1. **Annotation preparation.** The ingest route or service caller supplies input and selects the extension input mode,
   `NATIVE` or `STORED`. For JSON input, preparation applies any configured transformation, converts native extension
   values to stored strings and builds a `datawave.annotation.protobuf.v1.Annotation` instance. Preparation validates
   content, adds event information such as shard, UID, datatype, date and visibility, generates missing identifiers while
   preserving supplied identifiers, and sorts segments. The result is an immutable annotation ready for storage and
   projection.

   A separate extension codec configuration declares which stored extension values are decoded for field selection.
   Preparation retains those decoded values alongside the prepared annotation. Both the codec configuration and input
   mode are independent of projection profiles.

2. **Annotation and source storage.** The ingest or service write path stores the prepared annotation and its embedded
   source using the existing annotation persistence APIs. Storage uses the final identifiers established in preparation.

3. **Field projection.** The projection code in this module uses a projection profile to read the prepared annotation
   and decoded extension values. The profile selects annotation properties and defines field names, grouping and value
   formatting. Projection returns field names and formatted field values, preserving repeated occurrences and the
   grouping of related values.

4. **Field normalization and index writes.** The ingest or service write path applies the configured Datawave types and
   creates event, field-index and global-index entries for the destinations enabled by the profile. Event entries retain
   the formatted field values; index entries contain normalized terms.

5. **Optional text analysis.** When configured, an Analyzer reads the complete JSON representation of the prepared
   annotation and produces tokens. The write path sends those tokens through normalization and indexing and creates the
   configured term-frequency entries.

6. **Completion.** The write path finishes pending output, releases resources for the annotation and reports write
   counts. Ingest owns its mapper counters and metadata updates; the service owns its request or message handling.

Storage, projection and text analysis reuse the same prepared annotation and final identifiers. A valid annotation
without a matching projection profile still receives preparation and storage; projection and optional text analysis
are skipped.

## Simple example

The [binary-label annotation](src/test/resources/annotation-projection/accepted/binary-label.json) contains the label
`present` and a score of `0.75`. Its ingest
[profile](src/test/resources/annotation-projection/configuration/baseline-profiles.json)
describes how to turn those properties into fields. The
[expected answers](src/test/resources/annotation-projection/expected/binary-label.json) file for this annotation
includes:

| Field | Value |
| --- | --- |
| `BINARY_CATEGORY.aSource.bAll.vLabel` | `present` |
| `BINARY_SCORE.aSource.bAll.vLabel` | `0.75` |

The field name suffix uses Datawave grouping notation and identifies the source, segment and value. Sharing those suffix
values keeps the label associated with its own score.

## What this commit provides

This set of changes establishes reusable test inputs, expected answers and tests against existing annotation APIs.
The code that reads an annotation and produces the configured fields will be added separately in a future change set.

The helpers and tests included in this commit are:

- `AnnotationProjectionTestCases` loads JSON resources and builds annotation objects for tests.
- `AnnotationProjectionFixtureContractTest` checks the examples using existing annotation parsing, validation, hashing
  and serialization APIs.
- The [ingest tests](../../warehouse/ingest-annotation/src/test/resources/annotation-projection/README.md) reuse the
  examples to check Datawave Type normalization, input-file framing and annotation plus annotation source serializers.
  They also check that saved event/index terms agree with the expected field values.

The expected field values are authored independently of the code that will produce them. They provide a common basis
for testing the field-creation code and its ingest and service integrations.

## Reusing the test data

The module attaches a `tests` JAR containing the public `AnnotationProjectionTestCases` helper and resources under
`annotation-projection/`. Only that helper and those resources are included. The module's JUnit test class,
`AnnotationProjectionFixtureContractTest`, runs in this module and is excluded from the JAR; future test classes
should also be excluded by default. The helper and resources are also excluded from the production JAR.

Consumer tests depend on the matching Datawave release of `gov.nsa.datawave.core:datawave-core-annotation-projection`,
using Maven type `test-jar` and scope `test`. Consumers also provide the JUnit and Jackson dependencies used by the
helper; those test dependencies are not exported by the test JAR.

The test JAR is attached during `process-test-classes`, allowing downstream tests to use it in a reactor `test` build.

## See also

- [Shared test-data README](src/test/resources/annotation-projection/README.md) explains inputs, profiles and expected
  field names, field values and normalized terms. It covers raw versus complete annotations, extension input modes,
  expected identifiers and score formatting, and the shared test coverage and commands.
- [Ingest README](../../warehouse/ingest-annotation/src/test/resources/annotation-projection/README.md) describes the
  tests for normalization, reading annotation JSON files, and serializing annotation and source data. It explains the
  expected Accumulo entries and write counts, how event and index keys represent field values, and the configuration
  used to test each write destination separately. It also identifies the remaining integration checks for actual index
  writes and storage retention during scans and compaction.
