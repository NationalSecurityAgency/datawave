## Annotation Service

The annotation service is a DATAWAVE microservice that provides annotation storage, retrieval,
and update capabilities for the DATAWAVE ecosystem. The service supports federated reads across
both `annotation` and `truthmark` table pairs, source-metadata masking, and an asynchronous
ack/retry write pipeline with optional file-backup fallback.

### Annotation Context

*https://host:port/annotation/v1/*

---

### Deployment quick start

Use the same jar or image for all three roles:

| Profile | Responsibilities |
|:--------|:-----------------|
| `api` | REST reads and writes; publishes updates; no queue consumers. |
| `writer` | All enabled queue consumers; no REST API or direct API file fallback. |
| `combined` | API and all enabled queue consumers in one instance. |

Before starting a role, publish shared `annotation.yml` and its matching
`annotation-<role>.yml` overlay to Config Server. The files are supplied
in `service/src/main/config` and `docker/config`. Exactly one role profile and its
matching overlay marker are required. Keep `spring.application.name=annotation`.

```bash
java -jar service/target/annotation-service*-exec.jar \
  --spring.profiles.active=api,dev,remoteauth

java -jar service/target/annotation-service*-exec.jar \
  --spring.profiles.active=writer,dev,remoteauth
```

For a single instance, select `combined` explicitly. Put the role first
and environment/backend profiles afterward so deployment tuning can override its
defaults. The role and backend flags select messaging functions automatically;
remove explicit `spring.cloud.function.definition` and
`spring.cloud.stream.function.definition` settings from external configuration.

API instances need RabbitMQ routes, Accumulo for reads, and the identifier lookup
service. Writers need the configured output backend. All roles use local caches,
retain secured management endpoints, and can queue updates while writers are
stopped if the required durable routes exist.

For independent Compose pools, use the
[Docker split setup](../../../docker/README.md). The
[deployment reference](docs/deployment.md) covers backend flags, required routes,
health, discovery, scaling, file storage, and cutover.

### User API

| Method   | Operation                                                | Description                                                                  | Path Params                                        | Request Body     |
|:---------|:---------------------------------------------------------|:-----------------------------------------------------------------------------|:---------------------------------------------------|:-----------------|
| `GET`    | /source/{analyticHash}                                    | Retrieves the annotation source for the given analytic hash                 | [AnalyticHash]                                     | N/A              |
| `GET`    | /{idType}/{id}/types                                      | Lists the distinct annotation types for a document                          | [IdType], [Id]                                      | N/A              |
| `GET`    | /{idType}/{id}                                            | Retrieves all annotations for a document                                    | [IdType], [Id]                                      | N/A              |
| `GET`    | /{idType}/{id}/type/{annotationType}                      | Retrieves all annotations of a specific type for a document                 | [IdType], [Id], [AnnotationType]                   | N/A              |
| `GET`    | /{idType}/{id}/annotation/{annotationId}                  | Retrieves a single annotation by annotation ID                              | [IdType], [Id], [AnnotationId]                     | N/A              |
| `GET`    | /{idType}/{id}/annotation/{annotationId}/segment/{segmentHash} | Retrieves a single segment of an annotation                          | [IdType], [Id], [AnnotationId], [SegmentHash]      | N/A              |
| `POST`   | /{idType}/{id}/annotation                                 | Adds a new annotation for a document                                        | [IdType], [Id]                                      | [Annotation]     |
| `PUT`    | /{idType}/{id}/annotation/{annotationId}                  | Updates an existing annotation by linking a new version to the target       | [IdType], [Id], [AnnotationId]                     | [Annotation]     |

Users must possess the **AnnotationWriter** role to access the `POST` and `PUT` endpoints.

* See [AnnotationControllerV1] class for details

### Successful response rewriting

Deployments may provide one Spring bean qualified as `annotationResponseRewriter` that implements the starter's
`datawave.microservice.rest.response.ResponseRewriter` contract:

```java
ResponseEntity<?> rewriteResponse(ResponseEntity<?> response, ResponseRewriterContext context)
```

`datawave.microservice.rest.response.ResponseRewriterContext` mirrors the legacy web service's context and exposes the
caller's `DatawavePrincipal` (primary user and proxied users), user DN, and proxy servers. In the annotation service it
is implemented by the controller's per-request context, so it is always non-null and describes the authenticated caller.

Register the deployment implementation under that bean name (or with the matching qualifier):

```java
@Bean("annotationResponseRewriter")
ResponseRewriter annotationResponseRewriter(DeploymentResponseRewriter implementation) {
    return implementation;
}
```

The plugin receives the complete controller response before Spring serializes it and may replace the body, status,
and headers. It must be thread-safe; both the response and returned `ResponseEntity` must be non-null. Deploy the
plugin with a starter version compatible with the annotation service.

The hook runs once for successful HTTP `200` responses from all six `GET` endpoints and the `POST` and `PUT` endpoints,
after their Accumulo clients are returned. Non-`200` controller responses pass through unchanged. Authentication,
authorization, routing, and other framework-generated responses do not pass through the hook. The controller is enabled
only in `api` and `combined` roles; `writer`-only deployments are unaffected.

If no plugin is configured, the service logs a startup message and returns the original responses; encryption is
optional and is **not** enforced by the service. Deployments that require encryption must configure and verify a plugin.
For encrypted bodies, serialize using the application's configured `ObjectMapper`, including
`AnnotationJsonConfiguration`, return the transformed bytes with an appropriate content type, and remove or recalculate
any stale `Content-Length` header. The request must still satisfy the endpoint's JSON mapping and `consumes` rules.

#### Example: transforming the serialized payload

The example below (imports omitted) gets the response body as `byte[]`, reverses the bytes, and returns them in a new
response. A real plugin would replace the reversal with its own transformation, such as encryption.

```java
@Component("annotationResponseRewriter")
public class ReversingResponseRewriter implements ResponseRewriter {
    private final ObjectMapper objectMapper; // Spring's mapper, which includes AnnotationJsonConfiguration

    public ReversingResponseRewriter(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    @Override
    public ResponseEntity<?> rewriteResponse(ResponseEntity<?> response, ResponseRewriterContext context) {
        byte[] payload = toBytes(response.getBody());

        byte[] reversed = new byte[payload.length];
        for (int i = 0; i < payload.length; i++) {
            reversed[i] = payload[payload.length - 1 - i];
        }

        HttpHeaders headers = new HttpHeaders();
        headers.putAll(response.getHeaders());
        headers.remove(HttpHeaders.CONTENT_LENGTH);
        headers.setContentType(MediaType.APPLICATION_OCTET_STREAM);
        return ResponseEntity.status(response.getStatusCode()).headers(headers).body(reversed);
    }

    private byte[] toBytes(Object body) {
        if (body == null) {
            return new byte[0]; // no body
        } else if (body instanceof byte[]) {
            return (byte[]) body; // already raw bytes
        } else if (body instanceof String) {
            return ((String) body).getBytes(StandardCharsets.UTF_8); // plain text
        } else {
            try {
                return objectMapper.writeValueAsBytes(body); // Annotation, AnnotationSource, List, Map, ...
            } catch (JsonProcessingException e) {
                throw new IllegalStateException("Unable to serialize response", e);
            }
        }
    }
}
```

Notes on the example:

* Controller bodies are usually objects, such as an `AnnotationSource`, a `List<Annotation>`, or a `Map` of types.
  Serialize them with the injected Spring `ObjectMapper`, not `new ObjectMapper()`. A plain mapper lacks the annotation
  serializers and produces different JSON for protobuf-backed `Annotation`, `Segment`, and `AnnotationSource` values.
* Because the new response sets a concrete `Content-Type`, Spring MVC writes the `byte[]` body unchanged instead of
  serializing it again as JSON. Remove `Content-Length` so Spring recalculates it for the new body.
* Any exception thrown from `rewriteResponse` (for example, a serialization failure) or a `null` return produces a
  generic `500` without the original body.

If a configured plugin throws or returns `null`, the service returns a generic `500` response without the original body
or plugin exception details. For `POST` and `PUT`, this response-rewriting failure does not undo a write already durably
accepted by the broker or fallback writer; clients should account for that when deciding whether to retry.

### Architecture

#### Read Path (Federated + Truthmark)

Reads are performed via `FederatedAnnotationReader`, which fans out queries across
both the `annotation`/`annotationSource` table pair and the
`truthmark`/`truthmarkSource` table pair. This mirrors the legacy behavior in
`AnnotationManagerBean.RequestContext`.

The table names are configurable via `AnnotationProperties`:

| Property (YAML)                        | Default          | Description                              |
|:---------------------------------------|:-----------------|:-----------------------------------------|
| `annotation.annotation-table-name`     | `annotation`     | Primary annotation table                 |
| `annotation.annotation-source-table-name` | `annotationSource` | Primary annotation source table    |
| `annotation.truthmark-table-name`      | `truthmark`      | Truthmark annotation table (writes here) |
| `annotation.truthmark-source-table-name` | `truthmarkSource` | Truthmark annotation source table (writes here) |
| `annotation.mask-source-metadata`      | `["visibility"]` | Metadata keys to mask from sources     |
| `annotation.shard-table-name`          | `shard`          | Shard table for internal ID lookups     |

#### Source-Metadata Masking

When returning annotation sources injected into annotations, certain metadata
fields (e.g., `visibility`) are masked based on the `maskSourceMetadata`
configuration. This is applied **only** in `lookupAndInjectAnnotationSource`,
never in the `getAnnotationSource` endpoint.

#### Write Path (Microservice-Only)

The annotation service is the sole writer for truthmark tables. The monolith
ingest framework owns the `annotation`/`annotationSource` tables. Writes are
asynchronous via a message sink (`AnnotationConsumer` → `AccumuloAnnotationWriter`),
with configurable retry (`maxAttempts`, `failTimeoutMillis`,
`backoffIntervalMillis`) and optional file-backup fallback
(`fileAnnotationWriter`, injected as `@Autowired(required = false)`).

#### Write acceptance

`AnnotationPublisher` reports broker-confirmed acceptance only when RabbitMQ
acknowledges the message and has not returned it as unroutable. The writer saves
queued annotations asynchronously. Concurrent identical requests share a send;
retries use separate confirmations. Publication failures feed the existing retry
and optional file-fallback policy.

Annotation bindings use `application/x-protobuf`. See the
[deployment reference](docs/deployment.md#write-acceptance-and-fallback) for
confirmation, retry, and storage requirements.

### Test Data

The test suite includes sample annotation data for baseline testing:

* `service/src/test/resources/data/annotation_baseline.ndjson` — generated
  compatibility reference produced through the serialization code in
  `core/annotation`. It is retained with the service test resources for
  compatibility validation and is not currently loaded directly by the
  annotation-service unit tests.

### Test Certificates

The test suite includes SSL certificates suitable for local testing:

* `service/src/test/resources/ssl/host.p12` — Server certificate
* `service/src/test/resources/ssl/rootCA.p12` — Root certificate authority

### Roles

Users must possess the **AnnotationWriter** role to add or update annotations.
Query operations (`GET`) are available to any authenticated user.

### Configuration

Configuration is managed via `AnnotationProperties` (Spring `@ConfigurationProperties`
with prefix `annotation`). See [AnnotationProperties] for the full set of options,
including retry settings and ack timeout configuration.
