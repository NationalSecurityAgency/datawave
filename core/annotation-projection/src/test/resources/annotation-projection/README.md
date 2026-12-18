# Annotation Projection Test Data

These resources in this directory provide annotation inputs and expected answers for tests that turn annotation content
into Datawave fields. Warehouse ingest and annotation service tests can reuse these examples through this module's test
JAR. The examples are synthetic and do not depend on a particular producer or model.

## Background

The [Annotation Projection README](../../../../README.md) provides background on annotation projection and describes the
process for transforming data in the Annotation format into Datawave fields, values and index entries. Start by reading
that document if you have not already.

## Extending the Simple example

The [Annotation Projection README](../../../../README.md) presents an example of processing an annotation JSON file.
This section expands that example.

Start with [accepted/binary-label.json](accepted/binary-label.json), which contains a label of `present` and a score of `0.75`. Find the profile
for projecting this example in the `BINARY_LABEL` profile in [configuration/baseline-profiles.json](configuration/baseline-profiles.json),
then read [expected/binary-label.json](expected/binary-label.json).

The profile assigns the field names `BINARY_CATEGORY` and `BINARY_SCORE`. The expected full names include the same
source, segment and value identifiers using Datawave grouping notation:
`BINARY_CATEGORY.aSource.bAll.vLabel` and `BINARY_SCORE.aSource.bAll.vLabel`. Their values are `present` and `0.75`.
Each expected entry also records the normalized term used by Datawave for indexing; the ingest tests check that
conversion.

The `baselineProfilesMatchIndependentFieldMultisets()` test in
[AnnotationProjectorTest](../../java/datawave/annotation/projection/AnnotationProjectorTest.java) compiles the profile's
field-selection rules, runs the projector against the complete annotation and compares the fields with those saved
answers. It compares every occurrence, including repeated equal fields. Separate tests check the order of bindings,
segments, values, array elements and map keys.

Each expected entry records the base name, separate grouping components, complete field name, formatted value and
normalized index term. The projector returns the base name, grouping components and formatted value separately in a
`ProjectedField`. For example, `BINARY_SCORE` has formatted value `0.75`; the ingest tests apply `NumberType` and check
that its normalized term is `+ZE7.5`. Field formatting and Datawave Type normalization are separate operations.

The baseline profiles provided in this module currently cover text extraction, binary labels and multiclass labels,
with fourteen distinct base-field policies. Text extraction examples use `POINTS` regions and the content types
`PRINTED_TEXT` and `TEXT_IN_SCENE`. Content labels describe algorithmic results. Visibility controls are recorded
separately in annotation metadata.

## Directories and files

| Location | Purpose                                                                                                                                                      |
| --- |--------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `raw/extraction-*.json` | Single-region and multiple-region extraction inputs before any Datawave event information is added.                                                          |
| `accepted/` | Four complete annotations, including Datawave event information and annotation/source/segment/value identifiers.                                             |
| `expected/*.json` | Five sets of expected field names, grouping components, values and normalized index terms, representing the data we expect to find in Datawave after ingest. |
| `configuration/` | Field extraction profiles and extension parsing examples, including empty configurations and an invalid document with duplicate keys.                        |
| `raw/extension-*.json` | Sample extensions in both JSON and string forms that include data types such as exact numbers, Booleans, mixed arrays and unknown structures.                |
| `schema/` | The expected protobuf field inventory, an example containing every declared field and cases that test optional fields and accompanying defaults.             |
| `oracles/` | Literal expected hashes, formatted field values and decoded extension values.                                                                                |
| `provenance.json` | Synthetic authorship and content hashes for the two raw extraction examples.                                                                                 |

## Raw inputs versus Complete annotations

Annotations provide data for a document that typically exists within Datawave's Accumulo instance. Prior to ingest,
they are associated with a `shard`, `dataType` and `uid` that contains a reference to that event. Furthermore annotations
are considered complete only once the event date and visibility are added to the metadata.

For example, the raw single-region extraction input has no event information. Its counterpart with event information
contains `shard: "20261123_0"`, `dataType: "annotation"`, `uid: "1.2.3"`, and metadata containing
`created_date` and `visibility`. It also includes the expected source reference and identifiers. A raw input may already
contain supplied annotation, source, segment and value identifiers; those are separate from its Datawave event information.

The files under the `accepted/` directory are the expected results. Current tests load them directly. Preparation means
adding event information, filling in missing identifiers and ensuring that source references agree. Future preparation
tests will start with the raw inputs, add event information and complete missing identifiers, then compare the result
with the saved answer.

## How the Java tests can use these resources

`AnnotationProjectionTestCases` loads resources and uses Java builders to assemble inputs and expected results that may
be used in parameterized JUnit tests.

- `acceptedAnnotations()` supplies 32 complete-model cases, including variants of the four saved annotations.
- `scoreCases()` supplies absent, zero, negative-zero and other finite scores, with literal formatting and normalization
  answers.
- `sourceReferences()` lists supplied source identifiers and the identifiers expected after completion.
- `identityInputs()` pairs four inputs with their expected complete annotations. These cover missing identities and
  Unicode segment ordering; equal-hash segments retain their original relative order.
- `setupFailures()` and `preparationFailures()` provide invalid inputs for later rejection tests. The latter contains
  22 annotation cases; reason strings describe their intent rather than public error codes.

The helper and resources are shared through the test JAR. The test class itself runs in this module. See the
[module README](../../../../README.md) for the Maven dependency and JAR contents.

## What the current tests check

`AnnotationProjectionFixtureContractTest` checks parsing annotation JSON into protobuf objects, validating those objects,
JSON/binary round trips, optional-field presence, literal identity hashes, exact numeric values and boundary validation.
For example, it checks that an absent score differs from an explicitly supplied zero, and that quoted nonfinite scores
reach typed Float values for later validation.

`AnnotationProjectorTest` runs the field-selection implementation against the saved answers. Its cases cover profile
validation, presence-aware selection, formatting and grouping, repeated values, processing order, caller-supplied
resource checks and failures while collecting output. The tests also exercise immutable prepared extension state.

Complete configuration loading, annotation preparation and actual index writes remain integration work. The [ingest
tests](../../../../../../warehouse/ingest-annotation/src/test/resources/annotation-projection/README.md) check
normalization, input-file framing, persistence serializers and consistency between the saved field and index terms.

## A note on Annotation Extensions

An extension is a map of additional attributes attached to an annotation component such as a segment value. It carries
data beyond the standard annotation fields - for example a `stats` entry containing counts or measurements. Datawave's
protobuf format stores extension values as strings, so structured values such as objects and arrays must first be
encoded as JSON text. Extension decoders are defined in a separate extension codec configuration. Each annotation type
may be assigned a decoder for specific extension keys.

A component that uses the annotation projection code can set an input mode for extensions. The input mode describes
how extension values arrive at the annotation preparation code:

- NATIVE: values arrive in their original JSON form and are converted to Datawave’s stored string format once.
- STORED: values already use the stored string format and must not be encoded again.

After either input mode produces stored strings, declared extension values are decoded once for field selection.
Decoding must preserve JSON types and exact numeric values: large integers must not be rounded, tiny decimals must not
become zero, false must remain a Boolean, and "12" must remain a string. Values without a configured decoder remain
strings, even when their contents look like JSON objects or arrays.

The tests compare the examples with independently written decoded answers. They use BigInteger and BigDecimal to
preserve numeric precision and also check mixed arrays and nested objects.

Projector tests supply the prepared decoded values through `ProjectionEvaluationState.ExtensionValues`. They verify
selection and formatting without changing the strings stored in the annotation. Tests copy mutable maps and lists and
verify that reusing prepared state does not decode the same values again. Production input adaptation and bounded
decoding remain preparation responsibilities. The [semantic projection API](../../../../README.md#semantic-projection-api)
describes that handoff.

## Maintaining independent expected answers

- The expected values must be independent of the code being tested. Do not regenerate them by running the field-creation
  or ingest implementation. Producer-specific compatibility belongs to independently maintained consumer tests.
- Repeated equal fields and multiple values must be preserved when comparing results without assuming a global output
  order.
- The intended indexing contract uses full names for event and term-frequency fields and base names for ordinary
  field-index and global-index entries.
- For a full name `BASE.A.B.V`, `A` is `source.analyticHash`, `B` is `segmentHash` and `V` is `valueHash`.
- Source-description fields such as BINARY_SOURCE use the source’s analyticHash, a segment hash of "ALL" and a hash of
  the composed source label as grouping identifiers. To match upstream behavior, calculate the label hash before
  trimming whitespace from the emitted source label field value.
- For missing identifier cases, the test data specifies the exact values expected from Datawave's existing hashing methods.
- Score presence and Float rendering must be preserved, including `0.0` and `-0.0`. Score cases impose no probability
  range or rescaling. Padding cases check that text is composed before final trimming.
- Treat the wrapper examples and the all-fields example as serialization test cases. We'll be using these for future expansion,
  but they don't imply that ordinary ingest performs wrapper extraction or  field removal or masking. The all-fields
  example combines boundary properties for schema coverage and is not an ordinary valid ingest input.

The ingest test resources contain expected Accumulo entries and write counts, plus a configuration that tests each write
destination separately.

### Exact-number formatting

Exact-number answers preserve mathematical values without converting them through Float or Double. Fractional trailing
zeros are removed. Whole numbers use plain text below six trailing zeros and scientific notation at or above that
cutoff: `100000` stays `100000`, `1000000` becomes `1E+6`, and `1250000` stays `1250000` because it has only four trailing
zeros. Small fractions retain BigDecimal's compact scientific notation.

[scalar-format-vectors.json](oracles/scalar-format-vectors.json) records literal expected strings, including zero,
negative values and bounded positive/negative exponents. The model checks compare input and expected mathematical
values independently of plain or scientific notation. Projector tests separately check the exact emitted text.

Future integration tests will load the configuration, create fields from annotations, write the results and verify them
through database reads and queries. They will also check write counts and diagnostic output. When text analysis is
configured, they will check the generated tokens and term-frequency entries.

For both ingest and service writes, tests must verify that fields are created from the same prepared annotation that is
stored, with the same completed identifiers.

## Run the shared checks

From the worktree root:

```sh
mvn -o -B -pl core/annotation,core/annotation-projection -am test \
  -Dtest=AnnotationProjectorTest,AnnotationProjectionFixtureContractTest,AnnotationUtilsSortSegmentsTest,SegmentValueCompatibilityTest \
  -Dsurefire.failIfNoSpecifiedTests=false -DskipFormat -Dmaven.build.cache.enabled=false
```

- AnnotationProjectionFixtureContractTest checks the shared examples: annotation parsing and validation, preservation
  through JSON and binary serialization, optional fields, expected identifier hashes, score formatting, exact numeric
  values and JSON types.
- AnnotationUtilsSortSegmentsTest checks that segment hashes are filled in when missing, supplied hashes are preserved,
  and sorting produces consistent segment order and annotation IDs regardless of the original order.
- SegmentValueCompatibilityTest checks that older serialized segment values still load correctly. It also verifies that
  an absent score and an explicitly supplied zero remain distinguishable without changing the expected value hash.
- AnnotationProjectorTest compiles the field-selection rules and creates fields from prepared annotations, including
  the grouping, formatting, ordering and resource-limit cases described above.

`-am` includes the selected modules' reactor dependencies. Offline mode (`-o`) assumes their external dependencies are
already cached; omit it when Maven needs to resolve them. Formatting is disabled for this focused test run; Checkstyle
still executes.

These tests cover the test data, existing annotation utilities and core field projection. They do not execute common
preparation or actual index writes. The projector rejects present nonfinite scores defensively; common preparation must
still reject them on every route, including annotations without a matching profile.
