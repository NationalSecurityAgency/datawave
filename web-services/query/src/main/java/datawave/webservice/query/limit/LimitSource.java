package datawave.webservice.query.limit;

/**
 * Indicates the source of a query limit.
 */
enum LimitSource {
    // Came from default limits.
    DEFAULTS,
    // Came from a configured limit.
    CONFIG
}
