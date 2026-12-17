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

# ZkPojoPublisher

The interface [ZkPojoPublisher](ZkPojoPublisher.java) and its corresponding implementation [ZkPojoPublisherImpl](ZkPojoPublisherImpl.java) provides the ability to trigger and publish updates of a configured class instance to any subscribers using Zookeeper to listen for updates and triggering events. The class of the object type the publisher will deserialize and publish is supplied to the constructor, e.g. `new ZkPojoPublisherImpl<>(MyPojo.class)`. A publisher instance is configured via `setConfiguration()` with a [ZkPojoPublisherConfiguration](ZkPojoPublisherConfiguration.java), which supports the following:
* `namespace`: The Zookeeper namespace that the publisher nodes will be managed under. Overrides the namespace of `zkClientBuilder`.
* `zkClientBuilder`: An instance of [ZkClientBuilder](ZkClientBuilder.java).
* `hdfsConfigUrls`: A comma-delimited list of hadoop configuration files.
* `zkClientConnectTimeout` and `zkClientConnectTimeoutUnit`: How long setup waits for the Zookeeper client to connect. Defaults to 30 seconds.
* `zkCacheInitializationTimeout` and `zkCacheInitializationTimeoutUnit`: How long setup waits for the Zookeeper caches to initialize. Defaults to 30 seconds.
* `namespaceLockTimeout` and `namespaceLockTimeoutUnit`: How long setup waits for another publisher on the same server to release the namespace lock. Defaults to 90 seconds. See [Namespace lock](#namespace-lock).

A ZkPojoPublisher will attempt to reload and publish a new instance of its configured class when one of the following happens:

* The node `/<namespace>/path` is created or modified with non-empty data.
* The node `/<namespace>/trigger` is created, modified, or deleted.

Upon receiving a trigger event, the publisher will attempt to read and deserialize an instance of the configured class from the filepath stored in the data of the node `/<namespace>/path`. The file can be XML, JSON, or YAML. Use one of the following locations:
* HTTP(S): `https://config.example.org/query-limits.yaml`
* HDFS: `hdfs://namenode:8020/config/query-limits.yaml`
* Local file on each query server: `file:///config/query-limits.yaml` or `/config/query-limits.yaml`

Start YAML files with the document marker `---` on the first line so the publisher can detect the format.
Set `hdfsConfigUrls` to the Hadoop configuration URLs when using HDFS. The publisher uses the NameNode host and port or the HA nameservice in the HDFS URI.

The publisher reads the source file. It writes the attempt status to ZooKeeper. After replacing a file at the same location, update `/<namespace>/trigger` to reload it.

If an instance of the class is successfully deserialized from the file, it will be published to all non-closed listeners that have been registered to the publisher via `ZkPojoPublisher.createListener(Consumer<T>)`. The status of any triggered attempt will be recorded under the node `/<namespace>/attempts/<serverIpAddress>/latest`, which will always reflect the latest reload attempt. The data of the node will be JSON serialized from an instance of [PublishAttempt](PublishAttempt.java):
```js
{
    // The epoch timestamp in ms when the publish atempt was triggered.
    "timestamp":1786412869000,
    // The root trigger for the publish attempt. 
    // See Trigger for possible values.
    "cause":"PATH_NODE_MODIFIED",
    // The final status of the publish attempt.
    // See Status for possible values.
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

## Namespace lock

Only one publisher per server IP address can use a namespace at a time, so that publishers do not overwrite each other's `/<namespace>/attempts/<serverIpAddress>/latest` node. When set up, a publisher creates the ephemeral node `/<namespace>/attempts/<serverIpAddress>/lock`:
* Publishers on servers with different IP addresses use different lock nodes, and never block each other.
* If another Zookeeper session holds the lock node, setup waits up to `namespaceLockTimeout` for it to be released, and then fails.
* The lock is released when the publisher's Zookeeper client is closed by `shutdown()`, or when its Zookeeper session expires, e.g. after the server crashes. The default timeout of 90 seconds exceeds the default session timeout of 60 seconds, so a publisher restarted after a crash waits for the old session's lock to expire rather than failing. If the client builder uses a longer session timeout, increase `namespaceLockTimeout` to match.
* If the publisher's session expires while it is running, the publisher re-acquires the lock when it reconnects. If another session took the lock in the meantime, the publisher skips reloads, without recording attempts or publishing, until it re-acquires the lock.

To replace a running publisher with one that uses the same namespace, shut down the running publisher first.
