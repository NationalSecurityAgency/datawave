# ZkClientBuilder

[ZkClientBuilder](ZkClientBuilder.java) is a configurable builder for Curator `CuratorFramework` clients. It can be configured with the following:
* `connectString`: Required. Either a comma-delimited list of Zookeeper servers, e.g. `host1:2181,host2:2181`, or a path to a Zookeeper configuration file. If a file is given, the connect string is resolved from the servers listed in it.
* `namespace`: The namespace that all paths used by the client will be relative to. Optional.
* `sessionTimeoutMs`: The session timeout in milliseconds. Defaults to 60000.
* `connectionTimeoutMs`: The connection timeout in milliseconds. Defaults to 60000.
* `retryPolicyBuilder`: The [RetryPolicyBuilder](RetryPolicyBuilder.java) that creates the client's retry policy. Defaults to an [ExponentialBackoffRetryBuilder](ExponentialBackoffRetryBuilder.java) that retries 3 times, starting with a 1-second sleep. [RetryNTimesBuilder](RetryNTimesBuilder.java) is also available.

To create a client and wait for it to connect, use `buildAndStart()`. It throws a `TimeoutException` if the client does not connect within the given time, and closes the client before throwing.
```java
CuratorFramework client = new ZkClientBuilder()
                .setConnectString("localhost:2181")
                .setNamespace("myNamespace")
                .buildAndStart(30, TimeUnit.SECONDS);
```

To create a client without starting it, use `build()`. The caller is responsible for starting it.
```java
CuratorFramework client = new ZkClientBuilder()
                .setConnectString("localhost:2181")
                .setRetryPolicyBuilder(new RetryNTimesBuilder().setMaxRetries(10).setSleepBetweenRetriesMs(500))
                .build();
client.start();
```

In either case, the caller owns the client and must close it when finished. A `ZkClientBuilder` can be reused to create any number of clients. Use `duplicate()` to get an independent copy to modify, e.g. to create clients for different namespaces from the same base configuration:
```java
ZkClientBuilder base = new ZkClientBuilder().setConnectString("localhost:2181");
CuratorFramework fooClient = base.duplicate().setNamespace("foo").buildAndStart(30, TimeUnit.SECONDS);
CuratorFramework barClient = base.duplicate().setNamespace("bar").buildAndStart(30, TimeUnit.SECONDS);
```

The builder can also be configured as a Spring bean:
```xml
<bean id="zkClientBuilder" class="datawave.core.common.zookeeper.ZkClientBuilder">
    <property name="connectString" value="localhost:2181" />
    <property name="retryPolicyBuilder">
        <bean class="datawave.core.common.zookeeper.RetryNTimesBuilder">
            <property name="maxRetries" value="10" />
        </bean>
    </property>
</bean>
```

[ZkUtils](ZkUtils.java) provides `start(client, maxWaitTime, timeUnit)`, which starts a client and waits for it to connect, throwing a `TimeoutException` if it does not. Unlike `buildAndStart()`, it does not close the client on failure. `ZkUtils.isConnected(client)` returns whether a client is non-null and currently connected.

# ZkPojoPublisher

### Overview

The interface [ZkPojoPublisher](ZkPojoPublisher.java) and its corresponding implementation [ZkPojoPublisherImpl](ZkPojoPublisherImpl.java) provides the ability to trigger and publish updates of a configured class instance to any subscribers using Zookeeper to listen for updates and triggering events. The class of the object type the publisher will deserialize and publish is supplied to the constructor, e.g. `new ZkPojoPublisherImpl<>(MyPojo.class)`. A publisher instance is configured via `setConfiguration()` with a [ZkPojoPublisherConfiguration](ZkPojoPublisherConfiguration.java), which supports the following:
* `namespace`: The Zookeeper namespace that the publisher nodes will be managed under. Overrides the namespace of `zkClientBuilder`.
* `zkClientBuilder`: An instance of [ZkClientBuilder](ZkClientBuilder.java).
* `hdfsConfigUrls`: A comma-delimited list of hadoop configuration files.
* `zkClientConnectTimeout` and `zkClientConnectTimeoutUnit`: How long setup waits for the Zookeeper client to connect. Defaults to 30 seconds.
* `zkCacheInitializationTimeout` and `zkCacheInitializationTimeoutUnit`: How long setup waits for the Zookeeper caches to initialize. Defaults to 30 seconds.
* `namespaceLockTimeout` and `namespaceLockTimeoutUnit`: How long setup waits for another publisher on the same server to release the namespace lock. Defaults to 90 seconds. See [Namespace lock](#namespace-lock).
* `httpConnectionTimeout` and `httpConnectionTimeoutUnit`: How long to wait to establish an HTTP connection when loading the file from an HTTP(S) URL. Defaults to 15 seconds.
* `httpRequestTimeout` and `httpRequestTimeoutUnit`: How long to wait for an HTTP request to load the file from an HTTP(S) URL. Defaults to 15 seconds.

A ZkPojoPublisher will attempt to reload and publish a new instance of its configured class when one of the following happens:

* The node `/<namespace>/path` is created or modified with non-empty data.
* The node `/<namespace>/trigger` is created, modified, or deleted.

Upon receiving a trigger event, the publisher will attempt to read and deserialize an instance of the configured class from the filepath stored in the data of the node `/<namespace>/path`. The file can be XML, JSON, or YAML. Use one of the following locations:
* HTTP(S): `https://config.example.org/query-limits.yaml`
* HDFS: `hdfs://namenode:8020/config/query-limits.yaml`
* Local file on each query server: `file:///config/query-limits.yaml` or `/config/query-limits.yaml`

:bangbang: Start YAML files with the document marker `---` on the first line so the publisher can detect the format.
Set `hdfsConfigUrls` to the Hadoop configuration URLs when using HDFS. The publisher uses the NameNode host and port or the HA nameservice in the HDFS URI.

The publisher reads the source file. It writes the attempt status to ZooKeeper. After replacing a file at the same location, update `/<namespace>/trigger` to reload it.

If an instance of the class is successfully deserialized from the file, it will be published to all non-closed listeners that have been registered to the publisher via `ZkPojoPublisher.createListener(Consumer<T>)`. The status of any triggered attempt will be recorded under the node `/<namespace>/attempts/<serverIpAddress>/latest`, which will always reflect the latest reload attempt. The data of the node will be JSON serialized from an instance of [PublishAttempt](PublishAttempt.java). Its `cause` is a [PublishCause](PublishCause.java), and its `status` is a [PublishStatus](PublishStatus.java):

### PublishAttempt

```js
{
    // The epoch timestamp in ms when the publish atempt was triggered.
    "timestamp":1786412869000,
    // The root trigger for the publish attempt. 
    // See PublishCause for possible values.
    "cause":"PATH_NODE_MODIFIED",
    // The final status of the publish attempt.
    // See PublishStatus for possible values.
    "status":"SUCCESS",
    // A list of of any errors captured during the publish attempt, 
    // and any relevant stacktraces. 
    "errors": []    
    
}
```
An example of JSON where an error when trying to load the file occurred:
```js
{
    "timestamp":1786412869000,
    "cause":"PATH_NODE_MODIFIED",
    "status":"LOAD_ERROR",
    "errors": [
        {
            "message": "File not found: i/do/not/exist",
            // Truncated here for the example, but the full stacktrace would be included in production.
            "stacktrace": "java.nio.file.NoSuchFileException: i/do/not/exist\n\tat ...."
        }
    ]    
    
}
```
An example of JSON where one or more listeners threw an error after being supplied the new POJO:
```js
{
    "timestamp":1786412869000,
    "cause":"PATH_NODE_MODIFIED",
    "status":"LISTENER_ERROR",
    // and any relevant stacktraces. 
        "errors" : [ {
        "message" : "Exception thrown by listener datawave.core.common.zookeeper.ZkPojoPublisherImplTest$$Lambda$670/0x00000008403b5c40",
        // Truncated here for the example, but the full stacktrace would be included in production.
        "stacktrace" : "java.lang.NullPointerException: Something bad happened!\n\tat ...."
    }, {
        "message" : "Exception thrown by listener datawave.core.common.zookeeper.ZkPojoPublisherImplTest$$Lambda$671/0x00000008403b5040",
        // Truncated here for the example, but the full stacktrace would be included in production.
        "stacktrace" : "java.lang.IllegalArgumentException: I don't like this configuration.\n\tat ...."
    }, {
        "message" : "Exception thrown by listener datawave.core.common.zookeeper.ZkPojoPublisherImplTest$$Lambda$672/0x00000008403b5440",
        // Truncated here for the example, but the full stacktrace would be included in production.
        "stacktrace" : "java.lang.UnsupportedOperationException: Why do I even exist?\n\tat ...."
    } ]  
    
}
```

### Namespace lock

Only one publisher per server IP address can use a namespace at a time, so that publishers do not overwrite each other's `/<namespace>/attempts/<serverIpAddress>/latest` node. When set up, a publisher creates the ephemeral node `/<namespace>/attempts/<serverIpAddress>/lock`:
* Publishers on servers with different IP addresses use different lock nodes, and never block each other.
* If another Zookeeper session holds the lock node, setup waits up to `namespaceLockTimeout` for it to be released, and then fails.
* The lock is released when the publisher's Zookeeper client is closed by `shutdown()`, or when its Zookeeper session expires, e.g. after the server crashes. The default timeout of 90 seconds exceeds the default session timeout of 60 seconds, so a publisher restarted after a crash waits for the old session's lock to expire rather than failing. If the client builder uses a longer session timeout, increase `namespaceLockTimeout` to match.
* If the publisher's session expires while it is running, the publisher re-acquires the lock when it reconnects. If another session took the lock in the meantime, the publisher skips reloads, without recording attempts or publishing, until it re-acquires the lock.

To replace a running publisher with one that uses the same namespace, shut down the running publisher first.

# ZkMaterializedView

[ZkMaterializedView](ZkMaterializedView.java) is a base class for keeping an in-memory view of a Zookeeper node tree, backed by a Curator `CuratorCache`. Subclasses are expected to implement at a minimum, the method `rebuildLocalCaches()`, and one or more of `handleCreate()`, `handleChange()`, and `handleDelete()`.

### Internal Locking

`ZkMaterializedView` maintains an internal read-write lock that controls access to internal state members. The write lock is obtained by methods that will modify internal members, such as `start()`, `close()`, `rebuild()`, and `rebuildLocalCaches()`. A read lock is obtained by methods that handle a node event, i.e. `handleCreate()`, `handleChange()`, and `handleDelete()`. With a read lock, node events may be handled concurrently with each other, but never during a rebuild.

### Requirements

Subclasses are expected to:
- Implement `rebuildLocalCaches()`.
- Call `start()` after the subclass's own fields are initialized.
- Implement one or more of `handleCreate()`, `handleChange()`, `handleDelete()` to update the in-memory view based on node events.
- Override `onClose()` to implement closing the subclass's internal fields when `close()` is called.

### Rebuilds and health status

`ZkMaterializedView` internally tracks a health and synced status. Subclasses may access these via:
- `isHealthy()`: Returns whether the local view has been built from the cache, and no rebuild is currently running or has failed since. A healthy status always implies a synced status.
- `isSynced()`: Returns whether the current cache has loaded the tree since the connection was last interrupted. Applies only in the case of a RECONNECT.

### Methods
Subclasses can override the following:
- `rebuildLocalCaches()`: Rebuilds the in-memory view entirely from the current cache.
- `createCuratorCache(client)`: Optional. Creates the `CuratorCache` for the node tree to watch with the write lock. Override it to pass `CuratorCache.Options`; the cache must still watch the tree at `getPath()`. It is first called by `start()`, so it may use the subclass's own fields, and is called again each time the cache is replaced.
- `onClose()`: Optional. Releases the subclass's own resources, such as its in-memory view. It is called by `close()` with the write lock held, after the cache is closed.
- `handleCreate()`, `handleChange()`, and `handleDelete()`: Optional. Update the in-memory view for a single node event. They are called only for the event types given to the constructor, never for the root node, and with the read lock held, so events may be handled concurrently with each other but never during a rebuild.
- `onHandlerError(type, node, exception)`: Optional. Called when a handler throws, in which case the in-memory view may no longer reflect the tree. Logs the exception by default. It is called without holding any lock, so it may call `rebuild()` to restore the view. Later events are still handled.
- `onConnectionStateChanged(newState)`: Optional. Called without holding any lock after the view has handled a connection state change as described below.

Subclasses can use these methods instead of the view's internal state:
* `readLock()` and `writeLock()`: The view's locks, e.g. to keep a local update from interleaving with event handling.
* `currentNodes()` and `getNode(path)`: The nodes in the current cache, other than the root node. Hold a lock while using them, so that the cache is not replaced meanwhile. Both are empty before `start()`.

### Lifecycle

The Zookeeper client must be connected when the view is created. Subclasses call `start()` once their own fields are initialized. `start()` can only be called once. It creates the cache, registers a connection state listener with the client, and then starts the cache. If any step fails, the listener is removed, and the cache (if created) and view are closed.

The view is unhealthy until its cache has loaded the node tree, when the view is rebuilt from it and marked healthy. Check `isHealthy()` before relying on the view. Health then follows the client's connection state:
* `SUSPENDED`, `LOST`, or `READ_ONLY`: the view is marked unhealthy. A read-only connection is to a Zookeeper server that has lost its quorum, and so may serve stale data.
* `RECONNECTED`: the cache is replaced with a new one that reloads the node tree, since a `CuratorCache` does not signal when it has caught up with changes made while disconnected. The view stays unhealthy until the new cache has loaded, and is then rebuilt and marked healthy. Events still queued by the replaced cache are ignored.

Subclasses can use `isSynced()` to check whether the current cache has loaded the node tree and the connection has not been interrupted since, e.g. to decide whether the cache's contents can be trusted during a rebuild.

`close()` removes the connection state listener, closes the cache, marks the view unhealthy, and calls `onClose()`. It cannot be overridden. Neither `onHandlerError()` nor `onConnectionStateChanged()` is called once the view is closed. A closed view is never rebuilt and cannot be restarted. The caller owns the client and must close it separately.
