# Query Limit Enforcement

## Overview

This package contains the classes necessary for enforcing concurrent query limits for users and systems across a group of web servers. Query limit enforcement is done through the [QueryLimiter](QueryLimiter.java) class via its implementation, [QueryLimiterImpl](QueryLimiterImpl.java). Given a user, system, and query logic, it can determine if any of the following limits have been exceeded:

- The max allowed concurrent queries for the user.
- The max allowed concurrent queries of the query logic for the user.
- The max allowed concurrent queries for the system.
- The max allowed concurrent queries of the query logic for the system.
- The max allowed concurrent queries from a group of query logics, for the user or the system. See [Limit Configuration](#limit-configuration).

**Query limits are enforced if and only if all the following conditions are true:**
- `QueryLimiterImpl.setup()` has been called.
- The `QueryLimiter` instance is configured with a non-null `QueryLimitConfiguration`.
- The limiter mode is `ENFORCE`.
- The `QueryCountsCache` used by the QueryLimiter instance is in a healthy state. If it is not, limit checks fail open and every query is allowed.

Queries are tracked only while the limiter is connected to Zookeeper. A query marked active while the Zookeeper client is not connected is not tracked, and does not count towards any limits for its lifetime, even after the connection is restored.

Information about active queries is tracked and managed in Zookeeper. The following information for each query is tracked:

- The query ID (required).
- The user who submitted the query (required).
- The system the query was submitted on (optional). Defaults to `EMPTY_SYSTEM_FROM` if no system is provided.
- The query logic the query originated from (required).

## Configuration

The `QueryLimiterImpl` bean requires the following beans to be configured. See [QueryLimiterFactory.xml](../../../../../../../../deploy/configuration/src/main/resources/datawave/query/QueryLimiterFactory.xml) and [ZookeeperFactory.xml](../../../../../../../../deploy/configuration/src/main/resources/datawave/query/ZookeeperFactory.xml) for example configurations.
- A [ZkClientBuilder](../../../../../../../../../core/common-util/src/main/java/datawave/core/common/zookeeper/ZkClientBuilder.java) instance with the bean id `defaultZkClientBuilder`. This configures the Zookeeper client that will be used for Zookeeper operations.
- A single [QueryLimitConfiguration](QueryLimitConfiguration.java) instance. This contains the configured limits used by the `QueryLimiter` instance.
- A [QueryLimiterImplConfiguration](QueryLimiterImplConfiguration.java) bean named `queryLimiterConfig`, referencing the client builder and limit configuration. The heartbeat cache is created internally.

### Enabling the Query Limiter

By default, the query limiter will start the mode `DISABLED`. In this mode:
* A connection to Zookeeper will not be established. 

* Limits are not enforced. 
* Query information is not tracked in Zookeeper. 

This can be changed by setting the `mode` property of the configured `QueryLimiterImplConfiguration`. See [QueryLimiterMode](QueryLimiterMode.java) for all options.

### Tracking Settings

The `QueryLimiterImplConfiguration` also supports the following settings, used when tracking resources are initialized:
* `zkClientConnectTimeout` and `zkClientConnectTimeoutUnit`: How long to wait for the Zookeeper client to connect. Defaults to 30 seconds.
* `nodeCreationTimeout` and `nodeCreationTimeoutUnit`: How long to wait for the Zookeeper node of a query marked active to be created. If it is not created in time, marking the query active fails with an error. Defaults to 1 second.
* `heartbeatCleanupInterval` and `heartbeatCleanupIntervalUnit`: How often the heartbeat cache removes heartbeats that have been stopped. Defaults to 10 minutes.
* `queryLogicCacheTimeout` and `queryLogicCacheTimeoutUnit`: How long to wait for the `QueryLogicCache` to load from Zookeeper and become healthy. Defaults to 30 seconds.
* `queryCountsCacheTimeout` and `queryCountsCacheTimeoutUnit`: How long to wait for the `QueryCountsCache` to load from Zookeeper and become healthy. Defaults to 30 seconds.

If the Zookeeper client does not connect, or a cache does not become healthy, within its timeout, activation fails and the limiter enters the `FAILED` state. The `QueryLimiter` methods fail with an error in any state other than `READY`. A configuration refresh, or publishing a configuration via the query limit publisher, re-attempts activation.

### Spring/CDI Configuration Refresh

After updating configuration, call `Common/Configuration/refresh` to apply the new mode and limits. The limiter applies them together after the Spring context and refreshable CDI scope have finished refreshing.

Refreshing in `ENFORCE` or `TRACK_ONLY` preserves the existing ZooKeeper client, heartbeat cache, and tracked queries. Switching between these modes suspends or resumes enforcement while keeping query counts.

Switching to `DISABLED` closes tracking resources and clears this server's tracked queries. Re-enabling the limiter creates fresh resources and tracks subsequent queries.

ZooKeeper connection settings, heartbeat cleanup settings, node creation timeouts, and cache timeouts are used when tracking resources are initialized. Changing these settings requires restarting the application or disabling and re-enabling the limiter.

The query limit config publisher is replaced only if its configuration changed. If the namespace is unchanged, the current publisher is shut down before the new one is created. Updates published between will not be received. 

:bangbang: **Note**: A configuration refresh will always use the `QueryLimitConfiguration` in the configured `QueryLimiterImplConfiguration`. This will override any limits that were previously set via the query limit publisher. Trigger the publisher again after a refresh or restart to apply the published limits.

### Limit Configuration

Limits may be defined and customized on a per-user and per-system basis. They also may be defined for groups of query logics. On a platform-wide basis, the following may be configured:
- The default concurrent user query limit. This is the total concurrent queries a user may have running across all systems. May be overridden per user.
- The default concurrent system query limit. Primarily to avoid a system getting overloaded. If the value is set to a negative limit, or not set at all, no limit will be enforced by default on systems. A value of 0 is not permitted. May be overridden per system.

Custom limits for users, systems, and query logic groups are created by defining instances of the following classes and referencing them within the QueryLimitConfiguration bean:
- [UserLimitConfiguration](UserLimitConfiguration.java) - supports specifying:
  - The user DN.
  - The user's concurrent query limit. Overrides the default limit.
  - The user's concurrent query limit for different query logic groups. Overrides the default limits for the groups. Regex matching against group names is supported. Pattern uniqueness per user is enforced.
- [SystemLimitConfiguration](SystemLimitConfiguration.java) - supports specifying:
  - The system supplied via the `systemFrom` query parameter. Regex matching is supported, pattern uniqueness is enforced.
  - The systems' concurrent query limit. Overrides the default value. A negative value implies no limit. A value of 0 is not permitted. If not set, the default system query limit applies.
  - The systems' concurrent query limit for different query logic groups. Regex matching against group names is supported. Pattern uniqueness per system config is enforced.
  - Wildcard-only regex is forbidden for matching against systems when combined with a value of false for `countsAgainstUserLimits`. By default, systems will always count against user limits.
- [QueryLogicGroupLimitConfiguration](QueryLogicGroupLimitConfiguration.java) - supports specifying:
  - The group name.
  - The query logics included in the group. Regex matching is supported. Pattern uniqueness is enforced.
  - The default concurrent user query limit. This applies to the total concurrent queries a user may run that originate from a query logic in the group across all systems.

When using regex patterns in the configurations above, there is the possibility for exact matches, partial regex matches, and wildcard regex matches. The determination of the best limit to use for any particular system, query logic, or query logic group is done by sorting matches into the following 'matching buckets' (in best-match priority):

1. Exact match: We attempt to find an exact match first and use the associated limit.
2. Partial regex (non-wildcard-only): If we cannot find an exact match, then we attempt to find all partial matches, and see if any of their limits are met, checking against the lowest limits first.
3. Wildcard-only regex: In the case of no exact or partial matches, we use the wildcard match with the lowest limit.

## Dynamic Configuration Updates

The `QueryLimitConfiguration` for the `QueryLimiter` may be updated dynamically through Zookeeper. When the `QueryLimiterImplConfiguration` has a configuration for the publisher, the `QueryLimiter` will create a [ZkPojoPublisherImpl](../../../../../../../../../core/common-util/src/main/java/datawave/core/common/zookeeper/ZkPojoPublisherImpl.java) from it when activated, and subscribe to updates from that publisher. See the [ZkPojoPublisher README](../../../../../../../../../core/common-util/src/main/java/datawave/core/common/zookeeper/README.md) for more details.
- If no publisher configuration is supplied, no publisher will be created.
- If an error occurs while setting up the publisher, and the `QueryLimiter` has no actively tracked queries, the limiter will enter a `FAILED` state. Otherwise, the error will be logged, and activation for the limiter will be continued. The publisher configuration can only be updated via a restart or Spring/CDI refresh.
- If a valid `LimitProvider` cannot be created from the published `QueryLimitConfiguration`, no update will be applied to the `QueryLimiter`.

## Implementation

Checking limits and marking as active/inactive is done through the [QueryLimiter](QueryLimiter.java) class. The three main methods for interacting with the query limit feature are:
- `QueryLimiter.checkLimits()`: Will check if any limits will be met if a new query is created with the given user, query logic, and the current system.
- `QueryLimiter.markActive()`: Will mark a new query as active.
- `QueryLimiter.markInactive()`: Will mark a query as no longer active.

When a query is marked as active via `QueryLimiter.markActive()`, it will delegate to the [ActiveQueryTracker](ActiveQueryTracker.java) class, which will in turn create nodes in Zookeeper under the namespace `ActiveQueries`. When `ActiveQueryTracker.trackQuery()` is called, the following nodes will be created:

```
# Parent of the ephemeral query nodes. Created as a container node, so Zookeeper may remove it automatically when it is empty.
/queries

# An ephemeral node representing the active query. The data will be a byte array containing the user DN, system, and query logic of the query.
/queries/<queryId>

# Persistent nodes recording each distinct query logic seen in queries. These are never deleted by the query limiter.
/queryLogics
/queryLogics/<queryLogic>
```

`ActiveQueryTracker.trackQuery()` will return a [QueryHeartbeat](QueryHeartbeat.java) instance that contains a `PersistentNode` (provided by the Apache Curator library) wrapper around the ephemeral node listed above. The `PersistentNode` keeps the ephemeral node present in Zookeeper, recreating it if it is removed, e.g. after the Zookeeper session expires, until `QueryHeartbeat.stop()` is called. `QueryHeartbeat.stop()` deletes the node. If the webserver crashes, Zookeeper deletes the node automatically once the webserver's session expires.

The [QueryHeartbeatCache](QueryHeartbeatCache.java) holds the `QueryHeartbeat` instances for queries tracked by the server. When it is closed, it stops each heartbeat, and so deletes its ephemeral node, only while the Zookeeper client is connected. If the client is not connected, the heartbeats are not stopped before the cache is cleared. This avoids a slow shutdown while the client retries connecting to Zookeeper; the ephemeral nodes are removed by Zookeeper when the session ends.

NOTE: Only one `QueryHeartbeat` can be active per query ID. `ActiveQueryTracker.trackQuery()` throws a [QueryAlreadyTrackedException](QueryAlreadyTrackedException.java) if the node `/queries/<queryId>` already exists. On a single server, `QueryLimiterImpl` serializes tracking of the same query ID with a local striped lock. There is no lock across servers, since query IDs are UUIDs and collisions are not expected.

NOTE: When a null or blank system is provided to the `QueryLimiter`, the default system `EMPTY_SYSTEM_FROM` will be used instead.

## Caching Layer

The query limiter feature maintains local in-memory caches reflecting the distinct query logics and the total query counts for active queries within two classes:
- [QueryLogicCache](QueryLogicCache.java) - tracks the distinct query logics seen for all active queries
- [QueryCountsCache](QueryCountsCache.java) - tracks the total concurrent active queries for users and systems 

Both classes extend [ZkMaterializedView](../../../../../../../../../core/common-util/src/main/java/datawave/core/common/zookeeper/ZkMaterializedView.java), which uses a backing CuratorCache to listen for node creation/deletion events and update the local in-memory collections used when checking limits. See the `ZkMaterializedView` [README](../../../../../../../../../core/common-util/src/main/java/datawave/core/common/zookeeper/README.md) for more details.

When the server marks a query active or inactive, it updates its own caches immediately rather than waiting for the matching Zookeeper events, so its limit checks reflect its own queries right away. Until the matching events arrive, these local changes are kept across rebuilds: queries and query logics the server added are still counted, and queries the server stopped are not. Queries on other servers are reflected only once their Zookeeper events arrive.

The `QueryLogicCache` notifies its listeners, such as the [QueryLogicGroupLimitProvider](QueryLogicGroupLimitProvider.java), when query logics are added or removed, including differences found by a rebuild. These query logics are used when determining if a limit is met for a query logic group.


## HTTP Codes

The following HTTP status codes are available for responses from the webserver:
```
412-20  - Concurrent query limit exceeded
500-164 - Error checking concurrent query limits
```
