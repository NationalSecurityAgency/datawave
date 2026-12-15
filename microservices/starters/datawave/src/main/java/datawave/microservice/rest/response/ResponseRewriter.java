package datawave.microservice.rest.response;

import org.springframework.http.ResponseEntity;

/**
 * Rewrites a controller response before it is sent to the client. Implementations can be provided externally to add behavior such as response encryption,
 * redaction, or enrichment. Spring {@link ResponseEntity} objects are used so that implementations can modify the status, headers (e.g., Content-Type), and
 * body.
 *
 * <p>
 * Implementations are expected to be thread-safe, as a single instance will typically be shared across all requests.
 * </p>
 */
public interface ResponseRewriter {
    /**
     * Transform the given response. Implementations may modify, replace, or wrap the response. If the rewriter does not need to modify the response, it should
     * return it unchanged.
     *
     * @param response
     *            the original response produced by the controller, must not be null
     * @param context
     *            information about the request context (principal, DN, proxy servers, etc.)
     * @return the transformed response, must not be null
     */
    ResponseEntity<?> rewriteResponse(ResponseEntity<?> response, ResponseRewriterContext context);
}
