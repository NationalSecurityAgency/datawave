# Annotation projection

Annotation projection creates named Datawave fields from annotation content such as extracted text, labels and scores.
These fields can be indexed so users can search annotations and truthmarks using Datawave query. The shared code is
intended for warehouse ingest and the annotation service when writing annotation data to Accumulo.

## Processing stages

The complete workflow spans this module and its ingest and service integrations. This module implements field
projection and provides shared test inputs, expected answers and tests. Preparation, complete configuration loading,
actual index writes and optional text analysis remain integration work. The workflow below shows where each belongs.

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

This example follows a label and score from annotation content to the fields we want to index.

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

## What this module provides

The module compiles a profile's field-selection rules and applies them to an immutable
`datawave.annotation.protobuf.v1.Annotation` message after preparation. It delivers immutable `ProjectedField` objects
containing the binding ID, base field name, grouping components and formatted event value. Callers supply resource-limit
checks, collect those fields, normalize values for index entries and write to Accumulo.

### Bindings and projection

A **binding** is a configured rule that says which annotation properties to read, how to format or combine their values,
and which field name and grouping context to use. For example, one binding reads each annotation value's label into
`BINARY_CATEGORY`; another reads its score into `BINARY_SCORE`. Bindings run in the order listed in the profile. For each
binding that processes segments or values, those objects are visited in the order supplied in the prepared `Annotation`.
The [Bindings and scope](#bindings-and-scope) section below shows a complete binding configuration.

A binding selection path can use a **wildcard** (`*`) to read every immediate element of an array or every property value in a
map. This allows one binding to produce several values for the same field. For example, within a decoded `stats`
extension:

- **Array selection:** `$.extension.stats.labels[*]` reads each element of the `labels` array from the `stats` extension.
  If it contains `["cat", "dog"]`, the binding processes `cat` followed by `dog`, retaining the array's order.
- **Map selection:** `$.extension.stats.labelsByLanguage.*` reads each value from the `labelsByLanguage` JSON object in
  the `stats` extension, which is represented as a map. For `{"fr": "sortie", "en": "exit"}`, the binding processes
  `exit` followed by `sortie`. Map keys are sorted using Java `String.compareTo`, so `en` precedes `fr` regardless of
  their order in the input. The wildcard selects the property values; the keys determine their processing order.

See [Supported selection paths](#supported-selection-paths) for the path syntax and
[Structured extensions and prepared state](#structured-extensions-and-prepared-state) for how decoded data becomes
available to these selectors.

Projection retains every field occurrence it produces. If the same field name, grouping context and value occur twice,
both occurrences are returned. Different values within the same group also remain separate.

The prepared annotation is the input to projection and is also the content used for annotation storage. Completing
missing identifiers and sorting segments are preparation responsibilities. When a binding groups fields by source,
segment and value, projection uses the prepared `source.analyticHash`, `segmentHash` and `valueHash` strings unchanged.
It does not fill in or replace identifiers in the annotation, including `annotationId`, or change its content or segment
order. The resulting `ProjectedField` objects are separate output: formatting a score as field text, for example, leaves
the score in the annotation unchanged. This keeps the stored annotation and the fields derived from it associated with
the same prepared content and identifiers.

### Helpers and tests

The core tests compare field creation with expected answers written independently of the projector. A shared helper
supplies annotation examples that core, ingest and service tests can reuse. The following classes provide those inputs
and checks:

- `AnnotationProjectionTestCases` loads JSON resources and builds annotation objects for tests.
- `AnnotationProjectionFixtureContractTest` checks the examples using existing annotation parsing, validation, hashing
  and serialization APIs.
- `AnnotationProjectorTest` compiles profiles and creates fields to compare with independent expected answers. It also
  checks grouping, formatting, ordering, repeated values, resource-limit failures and prepared-state reuse.
- The [ingest tests](../../warehouse/ingest-annotation/src/test/resources/annotation-projection/README.md) reuse the
  examples to check Datawave Type normalization, input-file framing and annotation plus annotation source serializers.
  They also check that saved event/index terms agree with the expected field values.

The [shared test-data README](src/test/resources/annotation-projection/README.md) explains the inputs, configuration
examples and expected answers, and provides commands for running the checks.

## Semantic projection API

Use this API for the field-projection stage of the [processing workflow](#processing-stages): compile a profile during
setup, then apply its rules to each prepared annotation to create fields.

A projection profile describes how to turn annotation content into Datawave field names and values. The
**semantic** part of the profile specifies which annotation properties to read, how to format or combine their
values, and which grouping context to attach. The separate **datawave** part specifies the field's `Type`, the
values used for indexing, and the enabled event and index destinations. This library implements the semantic part.
The ingest handler or microservice that calls it supplies the Datawave configuration and performs normalization and
writes.

Start with [baseline-profiles.json](src/test/resources/annotation-projection/configuration/baseline-profiles.json),
which contains complete example profiles for text extraction, binary labels and multiclass labels. The binary-label
profile is paired with [binary-label.json](src/test/resources/annotation-projection/accepted/binary-label.json) and
its [expected fields](src/test/resources/annotation-projection/expected/binary-label.json). These are test
configurations and independently authored answers; a production configuration loader is planned in a later change.

### Bindings and scope

Each projection profile contains a list of **bindings**. A binding is one configured rule for producing a field. For example,
this binding from the binary-label profile produces a category field from each annotation value:

```json
{
  "id": "value",
  "scope": "value",
  "field": "BINARY_CATEGORY",
  "required": false,
  "expression": { "op": "select", "path": "$.value" },
  "format": "text",
  "grouping": { "kind": "source-segment-value" }
}
```

The `id` identifies the rule in configuration and error messages. `field` is the Datawave base field name, before
any grouping context is added. `scope` specifies which kind of annotation object the binding processes. The binding
runs separately for each existing object of that kind, and `$` refers to that object during each application:

| Scope | Object processed by the binding |
| --- | --- |
| `annotation` | The complete `Annotation`, once. |
| `source` | The embedded `AnnotationSource`, when present. |
| `segment` | Each `Segment`, in the order supplied by preparation. |
| `value` | Each `SegmentValue` within each segment, retaining its enclosing source and segment identities. |

In the example above, `$.value` means the `value` property of the current `SegmentValue`. The binding runs
separately for every value. It does not select all labels into one list and then try to pair them with scores or
identities from another list.

The [format](#formatting-field-values) setting determines the accepted input type and resulting field text.
The [required](#required-values-blank-output-and-trimming) setting determines what happens when the expression has no
result for an object the binding processes.

### Compiling a profile and creating fields

`CompiledSemanticProfile` holds the reusable mapping rules, and `AnnotationProjector` applies those rules to a prepared
annotation. The caller supplies the annotation, resource checks and a Java `Consumer<ProjectedField>`: a callback
that the projector invokes for each field it produces.

To use the annotation projection API, the calling component follows these steps:

1. During setup, parse and validate the complete configuration document. Pass a profile's `semantic` object,
   represented as a `Map<String, ?>`, to `CompiledSemanticProfile.compile`. This validates the binding properties,
   selection paths, formats and grouping rules and creates an immutable profile that can be reused. The calling
   component also validates the Datawave field policies, reserved field names and configured `Type` and Analyzer
   implementations.
2. Prepare one immutable `Annotation` with its final content and identities. Use that same object for annotation
   persistence and projection. Preparation is responsible for missing-ID completion, source-reference validation
   and segment ordering.
3. Call `AnnotationProjector.project` with the annotation, its compiled profile, the annotation's resource-limit
   checks, and a callback that receives the resulting fields.

For the binary-label example, the caller can collect the fields in a list. Here, `fieldCollector` adds each field to
that list as the projector produces it:

```java
CompiledSemanticProfile profile = CompiledSemanticProfile.compile(
        "binary-label-baseline", "BINARY_LABEL", semanticDefinition);

List<ProjectedField> fields = new ArrayList<>();
Consumer<ProjectedField> fieldCollector = fields::add;

AnnotationProjector projector = new AnnotationProjector();
projector.project(acceptedAnnotation, profile, annotationBudget, fieldCollector);
```

Here, `semanticDefinition` is the parsed `semantic` object from the example profile. `acceptedAnnotation` is the
built `Annotation` after preparation. `annotationBudget` implements `ProjectionWorkGuard`, described below, and
`fieldCollector` is a `Consumer<ProjectedField>` supplied by the calling component.
[AnnotationProjectorTest](src/test/java/datawave/annotation/projection/AnnotationProjectorTest.java) demonstrates
this sequence: `configured()` reads the example semantic definition, and the tests collect actual fields into a
list for comparison with independent answers.

A compiled projection profile applies to exactly its configured `annotationType`. For example, the `BINARY_LABEL` profile
cannot be used with a `MULTICLASS_LABEL` annotation. Choosing the applicable profile, or following the persistence
path when no profile is configured, is the calling component's responsibility.

### Projected fields and grouping context

The calling component passes a `Consumer<ProjectedField>` as the last argument to `AnnotationProjector.project`.
In the example above, this is `fieldCollector`. For each field it produces, the projector calls
`fieldCollector.accept(field)` to deliver the result to the caller.

The `ProjectedField` object carries the name, value and grouping information that the caller needs to collect fields,
normalize values and write event or index entries.
Each `ProjectedField` represents one field name/value pair before Datawave normalization and provides:

| Method | Value returned |
| --- | --- |
| `bindingId()` | The configured rule that produced the field, such as `value`. |
| `baseFieldName()` | The base field name, such as `BINARY_CATEGORY`. |
| `groupingComponents()` | The grouping context as separate components, such as `["aSource", "bAll", "vLabel"]`. An ungrouped field returns an empty list. |
| `eventValue()` | The formatted field value, such as `present`, before applying its configured Datawave `Type`. |

For the example annotation, the category has base name `BINARY_CATEGORY`, grouping context `aSource.bAll.vLabel`,
and event value `present`. The calling component can combine the base and context into the grouped field name
`BINARY_CATEGORY.aSource.bAll.vLabel`. The grouping components are the source's `analyticHash`, the segment's
`segmentHash`, and the value's `valueHash`, respectively. They associate fields such as category and score with the
same annotation value.

#### Where grouping hashes come from

The binding's `grouping.kind` setting determines which identifiers are used in the field name. For value fields, the
group identifies the source, segment and annotation value that produced the field. Several fields can therefore share
the same group even when their field names and text values differ.

| Grouping kind | `A` | `B` | `V` |
| --- | --- | --- | --- |
| `source-segment-value` | Prepared `source.analyticHash` | Prepared `segmentHash` | Prepared `valueHash` |
| `source-all-label` | Prepared `source.analyticHash` | Calculated hash of `"ALL"` | Calculated hash of the combined source label before trimming |
| `none` | No component | No component | No component |

For `source-segment-value`, hashes supplied by an external producer and present in the prepared annotation are reused
exactly. Preparation is responsible for completing missing source, segment and value identifiers using the existing
annotation hash functions. The projector then uses those prepared identifiers; a missing identifier required by the
grouping rule raises an error during projection.

Combining annotation properties into a field value does not itself request new hashes. The grouping rule remains
explicit. Only `source-all-label` calculates new B/V grouping components in the current implementation, as described
in [Grouping fields that describe the annotation source](#grouping-fields-that-describe-the-annotation-source).

Formatting and normalization are separate operations. For example, the score binding returns event text `0.75`. The
example's Datawave policy assigns `NumberType` to `BINARY_SCORE`, which normalizes that text to the index term
`+ZE7.5`. The annotation projector produces the event text; Datawave indexing code applies the `Type`. Both answers
appear in [the expected binary-label fields](src/test/resources/annotation-projection/expected/binary-label.json).

### Selecting and combining values

The binding's `expression` describes how to obtain a value from the object selected by its
[scope](#bindings-and-scope). It can read a property, supply a fixed string or combine several properties into one
field value. The supported expression operations are:

| Operation | Behavior |
| --- | --- |
| `select` | Reads a property or explicitly selected array/map elements using the configured path. |
| `literal` | Supplies a configured string, such as a prefix. Numeric and Boolean literals are not supported. |
| `format` | Converts one selected value to text using one of the formats below. |
| `concat` | Joins all supplied operands with the configured delimiter. If an operand is missing, the combined result is missing. |
| `join-nonblank` | Joins the operands that are present and nonblank. If none remain, the combined result is missing. |

The `BINARY_RESULT` binding in
[baseline-profiles.json](src/test/resources/annotation-projection/configuration/baseline-profiles.json) shows
`concat`: it selects the current value's label, formats its score, and joins them with `:` to produce
`present:0.75`. The source bindings show `join-nonblank`, which combines model, engine and optional platform names.

The `BINARY_RESULT` binding uses `source-segment-value` grouping, so it retains the prepared value's A/B/V identifiers
even though its text combines two properties. For example, all three fields below refer to the same annotation value:

```text
BINARY_CATEGORY.aSource.bAll.vLabel = present
BINARY_SCORE.aSource.bAll.vLabel = 0.75
BINARY_RESULT.aSource.bAll.vLabel = present:0.75
```

Keeping the same suffix allows queries to correlate the label, score and combined result. The `valueHash` identifies
the annotation value from which these fields were derived; it is not recalculated from each field's emitted text.

Each operand inside `concat`, `join-nonblank` or a nested `format` must produce at most one result for the object
being processed. Wildcard selectors are not allowed in those operands, because combining several independent result
lists would leave their pairing undefined. A standalone binding may use a wildcard to produce several field values.

### Formatting field values

Formatting converts each expression result to the text returned in a `ProjectedField`. The binding's `format` property
specifies both the accepted input type and the text representation to produce. A semantic binding has no separate
`type` property. Each format accepts the input type shown below:

| Binding format | Accepted input and resulting text |
| --- | --- |
| `text` | A string, retained for later blank checking and trimming. |
| `java-float-text` | A finite protobuf Float score, using `Float.toString`, including `0.0` and `-0.0`. |
| `json-number-text` | An exact number, preserving its mathematical value with `BigDecimal` formatting. For example, `12.5000` becomes `12.5`; a very small number can use scientific notation. |
| `boolean-text` | A Boolean, producing `true` or `false`. |

The selected property's actual type comes from the annotation's protobuf schema or, for a decoded extension value,
from the prepared JSON content. Profile compilation checks types that the schema makes known in advance. For example,
`$.score` in a value binding is a Float property, so configuring it with `format: "text"` fails compilation. Decoded
extension properties can have different types in different annotations, so their actual values are checked when
projection runs.

These formats check the actual selected type. A string containing `"12"` remains a string; it is not automatically
accepted by `json-number-text`. Similarly, `false` is a present Boolean value and produces a field.
[scalar-format-vectors.json](src/test/resources/annotation-projection/oracles/scalar-format-vectors.json) contains
concrete successful and rejected conversions.

The separate `typeClass` setting under the profile's `datawave.fields` section controls normalization of the resulting
field text for indexing. In the binary-label example, the score binding uses `format: "java-float-text"` to read a Float
and produce text such as `0.75`. The `BINARY_SCORE` field policy assigns `datawave.data.type.NumberType` to normalize
that text into an index term. The semantic input-type check and Datawave Type normalization happen at different stages.

Exact numbers preserve their mathematical value and drop fractional trailing zeros. Whole numbers use scientific
notation when they end in six or more zeros: `100` stays `100`, `100000` stays `100000`, `1000000` becomes `1E+6`,
and `12000000` becomes `1.2E+7`. This counts trailing zeros rather than total digits, so `1250000` stays `1250000`.
Every significant digit is retained without rounding.

Equivalent values produce the same text across supported Java numeric types: `100`, `100L`, BigInteger 100 and
BigDecimal 100.000 all produce `100`. Zero produces `0`. Small fractions retain `BigDecimal` formatting, including
scientific notation for values such as `0.0000001`, which becomes `1E-7`. Large positive and negative exponents
remain compact. Datawave Type normalization happens afterward in the calling component. For fields configured with
`NumberType`, the normalized scientific exponent must be between -26 and 25.

### Required values, blank output, and trimming

A binding can encounter a missing property, an empty string or text with leading or trailing spaces. The `required`
setting, blank omission and trimming handle these cases at different points in field creation.

For a `select` expression, **presence** means the selection path found a value in the prepared annotation's property
view. For example, `$.score` looks for the score of the current `SegmentValue`. The selector reports whether it found a
result separately from whether that result eventually produces a field. An empty string, zero and Boolean `false` all
count as results when selected.

The field `required` within a projection profile binding controls what happens when an expression has no result. If
`required` is false, a missing score produces no score field; if `required` is set to `true`, a required missing score
raises `ProjectionException`.

A selected value must have the input type required by the binding's `format`, even when `required` is false. For
example, `boolean-text` accepts the Boolean `false` but rejects the string `"false"` with `ProjectionException`.
Setting `required` to false permits a missing result; it does not permit a result of the wrong type.

For a composed expression, which generates a combined value from multiple properties in the prepared annotation,
`required` applies to the result of the whole expression. `concat` has no result if an operand is missing.
`join-nonblank` has no result if all operands are missing or blank, because it skips those operands.

The binding's `scope` setting determines which values from the prepared annotation receive that check. For example, a
binding with `scope: "value"` and a selection path of `$.score` runs once for each `SegmentValue`. With `required: true`,
every value it processes must have a score. If a segment contains no values, there are no `SegmentValue` objects to
process and the binding does not run for that segment.

Similarly, a binding with `scope: "source"` runs against the annotation's embedded `AnnotationSource` when one exists.
If that source exists, a required binding must find a result within it. If the annotation has no embedded source, the
binding does not run, even with `required: true`. The `required` setting requires a result from each object the binding
processes; it does not require the annotation to contain those objects. Preparation separately validates whether the
annotation has the source, segments and other content required by the ingest or service write path.

#### How protobuf presence affects selection

Projection reads a prepared protobuf message, whose presence rules can differ from whether a property appeared in the
original JSON. These rules determine which properties are available to a selector.

`ProjectionEvaluationState` builds the property view from the prepared protobuf message. For optional properties such
as `SegmentValue.score`, it uses protobuf's `hasField` check to distinguish an unset property from one explicitly set
to its default. An absent score is left out of the view; an explicitly supplied zero score is included as a Float value
of `0.0`.

`SegmentValue.value` is a string without explicit protobuf presence. Its getter returns `""` when unset, and the
property view includes that default. Once the protobuf message has been built, selecting `$.value` therefore returns
`""` both when the input supplied an empty string and when it omitted the property. Note that this checks the prepared
protobuf model; it does not check whether the original JSON contained a `value` key.

#### Omitting blank field values

To avoid creating fields from empty or whitespace-only output, the projector applies the profile's
`semantic.output.omitBlank` setting. A blank formatted value produces no field when that setting is `true`. The current
profile format requires `omitBlank` to be set to `true`. A string is blank if it is empty or every character satisfies
Java's `Character.isWhitespace` check. Omitting the field means no `ProjectedField` is delivered to the caller for that
result; the value in the prepared annotation stays unchanged.

An empty string can satisfy a required `select` binding and still produce no field when `omitBlank` is set to `true`.
The following examples assume an existing `SegmentValue`, the appropriate format and valid grouping information:

| Property selected by the binding | Result of selection | Outcome with `required: true` and `omitBlank: true` |
| --- | --- | --- |
| `score` omitted | No result | Raises `ProjectionException`. |
| `score` explicitly set to zero | Float `0.0` | Produces a field with value `"0.0"`. |
| `value` explicitly set to `""` | Empty string | Satisfies `required`; produces no field. |
| `value` omitted | Protobuf default `""` | Satisfies `required`; produces no field. |
| `value` set to spaces | Whitespace string | Satisfies `required`; produces no field. |

#### Combining values and trimming the output

The annotation projector combines expression operands before checking for blank output and applying `String.trim`. For
example, a label of `" label "` and score `0.0` produce `"label :0.0"`, retaining the space before the colon. It
does not trim each operand first.

#### Grouping fields that describe the annotation source

A source-label binding produces a field that describes the annotation's source. For example, the `BINARY_SOURCE`
binding combines the source's model, engine and optional platform into one label. With `source-all-label` grouping,
the full field name has the form `BINARY_SOURCE.A.B.V`, using these grouping components:

| Component | Value used |
| --- | --- |
| `A` | The prepared source's existing `analyticHash`. |
| `B` | A hash of the fixed text `"ALL"`, identifying this as a source-wide field. |
| `V` | A hash of the combined source label, including any leading or trailing whitespace. |

Both grouping hashes use the configured `murmur3-32-unencoded-chars-v1` strategy. The projector calculates the label
hash before applying `String.trim` to the emitted field value. For example, a model of `" model "` and an engine of
`"engine"` combine into `" model :engine"`. That complete string is hashed for `V`; the emitted field value is
`"model :engine"` after trimming.

The calculated hashes supply grouping components for the generated field. The prepared annotation's source, segments,
values and their identifiers remain unchanged. This source binding has no enclosing `SegmentValue` whose B/V it could
reuse, so its explicit `source-all-label` rule supplies those components. A value-scoped binding using
`source-segment-value` continues to use its prepared segment/value hashes even when it combines properties.

The `compositionAndSyntheticHashPrecedeFinalTrim()` test in
[AnnotationProjectorTest](src/test/java/datawave/annotation/projection/AnnotationProjectorTest.java) checks the label,
grouping hashes and unchanged source content in this example.

### Structured extensions and prepared state

Segment values can carry additional data in their `extension` map, such as a `stats` object containing counts
or measurements. See [Annotation extensions](src/test/resources/annotation-projection/README.md#a-note-on-annotation-extensions)
for the stored representation and the `NATIVE` and `STORED` input modes.

Structured extensions require an additional preparation step because `AnnotationV1` stores extension entries as
strings. [structured-codecs.json](src/test/resources/annotation-projection/configuration/structured-codecs.json)
declares that `stats` is JSON for the example `FUTURE` annotation type.
[exact-extension-profile.json](src/test/resources/annotation-projection/configuration/exact-extension-profile.json)
then selects `$.extension.stats.count` and `$.extension.stats.enabled`. Its [expected
fields](src/test/resources/annotation-projection/expected/extension-numeric-boolean-projection.json) include the
exact number `9007199254740993` and Boolean text `false`.

Preparation supplies the decoded interpretation of declared extension entries through
`ProjectionEvaluationState.ExtensionValues`. Entries without a declaration retain their stored strings, even when
the text looks like JSON. The callback receives both the key and stored value, since different annotation values
can have different content under the same key.

Prepared state holds the annotation and the decoded extension values used by selectors. The caller can create this
state once and reuse it for projection calls, keeping those calls from repeating extension decoding:

```java
ProjectionEvaluationState state = ProjectionEvaluationState.from(
        acceptedAnnotation, preparedExtensionValues, annotationBudget);

projector.project(state, profile, fieldCollector);
```

`preparedExtensionValues` supplies validated strings, exact numbers, Booleans, maps or lists. The state copies
mutable containers and retains the original accepted annotation without changing its stored extension strings.
Reusing the state avoids repeating the callback; each projection still counts its own processing work. The
callback's JSON decoding must enforce preparation limits before returning values. The state-construction checks
cannot limit allocations performed inside that callback. The `declaredExtensionsRetainExactNumbersAndFalse()` and
`preparedExtensionTreesOwnTheirMapsAndListsAndDecodeOnlyOnce()` tests show the input and ownership rules.

### Resource limits

Large annotations, nested extension data and wildcard selections can require many property lookups and produce a large
number of fields. Resource limits let the ingest or service caller bound that processing work and the size of temporary
data created while processing one annotation.

`ProjectionWorkGuard` connects projection to the calling component's resource limits for one annotation. The
component implements its methods to check the remaining budget and throw when a hard limit would be exceeded:

| Method | Work or allocation checked |
| --- | --- |
| `incrementTreeNodeCount(depth)` | Counts each object, array or scalar in the internal selection data, and checks nesting before allocating its representation. |
| `incrementSelectorSteps(count)` | Counts scope traversal, property lookups including misses, and wildcard children before expanding them. |
| `checkTemporaryStringLength(length)` | Checks the total proposed UTF-16 length of one temporary string, or a conservative upper bound, before composition or numeric formatting. Also checks existing strings and map keys during preparation of the property view. This is a length check, not an incremental append size or cumulative counter; downstream UTF-8 field and mutation limits are separate checks. |
| `incrementCandidateCount()` | Counts each produced field before delivering it to the callback, including equal values that the calling component may later combine. |

The projector uses the supplied budget throughout and does not reset it when processing another binding or reusing
prepared state. The finite `CountingGuard` in
[AnnotationProjectorTest](src/test/java/datawave/annotation/projection/AnnotationProjectorTest.java) demonstrates
these checks. Production limits, field overflow policies and mutation accounting belong to the calling integration.

### Collecting fields and handling errors

The caller supplies a callback to receive each field; the [API example](#compiling-a-profile-and-creating-fields) names
it `fieldCollector`. This callback is the handoff from field creation to the caller's collection, field-policy checks,
normalization and write logic.

Field values are delivered as they are produced. Repeated values are retained, and a later error does not undo fields
already delivered. The caller decides how to handle those results if projection fails, including a failure from the
[resource checks](#resource-limits). `ProjectedField` equality includes the binding ID, so it is not a
field-name/value-only deduplication rule. Field combination happens after each produced field has been counted.

### Supported selection paths

The `path` in a `select` expression identifies the property or collection element to read from the binding's current
object. For example, `$.score` in a [value-scoped binding](#bindings-and-scope) reads the current `SegmentValue`'s score.

Selection paths use the `scoped-paths-v1` subset of JSONPath: `$` for the current object, dot properties such as
`$.value`, quoted map keys such as `$.extension['key.with.dot']`, nonnegative array indexes, and child wildcards
such as `$.extension.items[*]`. Arrays retain their order; map wildcards visit keys in Java `String.compareTo`
order. Filters, recursive descent, slices, unions, functions and negative indexes are rejected during compilation.
The internal implementation uses Jayway JSONPath 2.10.0 and checks the supported grammar and resource limits before
evaluating paths. Expression nesting is limited to 32 levels.

The [array and map examples](#bindings-and-projection) show wildcard selection and the order in which its results are
processed.

## Reusing the test data

Ingest and service tests need the same annotation examples and independent expected answers used by the core tests.
This module publishes that data and its helper in a test JAR so consumers can reuse them with the matching Datawave
release.

The module attaches a `tests` JAR containing the public `AnnotationProjectionTestCases` helper and resources under
`annotation-projection/`. Only that helper and those resources are included. The module's JUnit test classes, including
`AnnotationProjectionFixtureContractTest` and `AnnotationProjectorTest`, run in this module and are excluded from the
JAR; future test classes should also be excluded by default. The helper and resources are also excluded from the
production JAR.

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
