package datawave.springframework.integration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;

import java.io.InputStream;
import java.util.Properties;

import javax.enterprise.inject.Instance;
import javax.enterprise.inject.Produces;
import javax.inject.Inject;

import org.apache.curator.test.TestingServer;
import org.apache.log4j.Logger;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.asset.EmptyAsset;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.context.ApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.core.query.logic.QueryLogic;
import datawave.core.query.logic.composite.CompositeQueryLogic;
import datawave.core.query.result.event.DefaultResponseObjectFactory;
import datawave.microservice.query.config.QueryExpirationProperties;
import datawave.query.discovery.DiscoveryLogic;
import datawave.query.metrics.QueryMetricQueryLogic;
import datawave.query.planner.BooleanChunkingQueryPlanner;
import datawave.query.planner.DefaultQueryPlanner;
import datawave.query.planner.FacetedQueryPlanner;
import datawave.query.tables.CountingShardQueryLogic;
import datawave.query.tables.IndexQueryLogic;
import datawave.query.tables.ParentQueryLogic;
import datawave.query.tables.ShardQueryLogic;
import datawave.query.tables.TLDQueryLogic;
import datawave.query.tables.facets.FacetedQueryLogic;
import datawave.query.tables.shard.FieldIndexCountQueryLogic;
import datawave.query.transformer.EventQueryDataDecoratorTransformer;
import datawave.query.util.DateIndexHelperFactory;
import datawave.security.authorization.DatawavePrincipal;
import datawave.security.cert.SSLStores;
import datawave.security.system.CallerPrincipal;
import datawave.security.system.ServerPrincipal;
import datawave.webservice.common.json.DefaultMapperDecorator;
import datawave.webservice.edgedictionary.RemoteEdgeDictionary;
import datawave.webservice.query.limit.QueryLimiterImpl;
import datawave.webservice.query.limit.QueryLimiterImplConfiguration;
import datawave.webservice.query.limit.QueryLimiterMode;
import datawave.webservice.query.logic.QueryLogicFactoryImpl;
import datawave.webservice.results.cached.CachedResultsConfiguration;

/**
 * This test ensures that our various spring contexts can be deployed successfully to WildFly.
 */
@ExtendWith(ArquillianExtension.class)
public class WiredQueryExecutorBeanTest {

    private static final Logger log = Logger.getLogger(WiredQueryExecutorBeanTest.class);

    /**
     * The system property that ZookeeperTestContext.xml reads the connect string for defaultZkClientBuilder from.
     */
    private static final String ZOOKEEPER_HOSTS_PROPERTY = "test.zookeeper.hosts";

    /**
     * Zookeeper testing server for the query limiter and its limit configuration publisher.
     */
    private static TestingServer zookeeperServer;

    @Inject
    @SuppressWarnings("CdiInjectionPointsInspection")
    ApplicationContext ctx;

    /**
     * The embedded Weld container does not honor the limiter's EJB {@code @Singleton}, so the limiter is looked up only by the test that needs it, rather than
     * a new one being created and connected to Zookeeper for every test.
     */
    @Inject
    Instance<QueryLimiterImpl> queryLimiterInstance;

    @Produces
    @ServerPrincipal
    public DatawavePrincipal produceServerPrincipal() {
        return new DatawavePrincipal();
    }

    @Deployment
    public static JavaArchive createDeployment() throws Exception {
        System.setProperty("cdi.bean.context", "springFrameworkBeanRefContext.xml");
        // Set system properties that are normally set by the WildFly container, and needed for test deployment.
        try (InputStream is = WiredQueryExecutorBeanTest.class.getResourceAsStream("/test-system-properties.properties")) {
            Properties systemProperties = System.getProperties();
            systemProperties.load(is);
            System.setProperties(systemProperties);
        }

        // Start the Zookeeper testing server here rather than in a @BeforeAll method, since Arquillian deploys, and thereby creates the Spring context, before
        // any @BeforeAll method is called.
        zookeeperServer = new TestingServer();
        System.setProperty(ZOOKEEPER_HOSTS_PROPERTY, zookeeperServer.getConnectString());

        return ShrinkWrap.create(JavaArchive.class)
                        .addPackages(true, "org.apache.deltaspike", "io.astefanutti.metrics.cdi", "datawave.data.type", "datawave.query.language.parser.jexl",
                                        "datawave.query.language.functions.jexl", "datawave.webservice.query.configuration", "datawave.configuration")
                        .addClasses(DefaultResponseObjectFactory.class, QueryExpirationProperties.class, FacetedQueryPlanner.class, FacetedQueryLogic.class,
                                        DefaultQueryPlanner.class, BooleanChunkingQueryPlanner.class, ShardQueryLogic.class, CountingShardQueryLogic.class,
                                        EventQueryDataDecoratorTransformer.class, FieldIndexCountQueryLogic.class, CompositeQueryLogic.class,
                                        QueryMetricQueryLogic.class, TLDQueryLogic.class, ParentQueryLogic.class, DiscoveryLogic.class, IndexQueryLogic.class,
                                        QueryLogicFactoryImpl.class, CachedResultsConfiguration.class, DateIndexHelperFactory.class,
                                        DefaultMapperDecorator.class, QueryLimiterImpl.class)
                        .addAsManifestResource(EmptyAsset.INSTANCE, "beans.xml");
    }

    @AfterAll
    public static void tearDown() throws Exception {
        if (zookeeperServer != null) {
            zookeeperServer.close();
        }
        System.clearProperty(ZOOKEEPER_HOSTS_PROPERTY);
    }

    /**
     * Verify that the query limiter was created from the deployed Spring configuration, and activates against Zookeeper.
     */
    @Test
    public void testQueryLimiterInitialization() {
        QueryLimiterImpl queryLimiter = queryLimiterInstance.get();
        try {
            assertNotNull(queryLimiter);
            assertEquals(QueryLimiterImpl.State.READY, queryLimiter.getState());
            QueryLimiterImplConfiguration config = (QueryLimiterImplConfiguration) ReflectionTestUtils.getField(queryLimiter, "config");
            assertNotNull(config);
            assertEquals(QueryLimiterMode.ENFORCE, config.getMode());
        } finally {
            // Close the limiter, and its Zookeeper client and limit configuration publisher, before the Zookeeper testing server is stopped.
            queryLimiterInstance.destroy(queryLimiter);
        }
    }
    
    /**
     * Verify that {@link #ctx} was successfully created and contains relevant beans.
     */
    @Test
    public void testCreatingContext() {
        DefaultQueryPlanner defaultQueryPlanner = ctx.getBean("DefaultQueryPlanner", DefaultQueryPlanner.class);
        assertNotNull(defaultQueryPlanner);
    }

    /**
     * Ensure that we can:
     * <ol>
     * <li>Generate a query logic via XML configuration.</li>
     * <li>Inject an XML-generated reference bean into the generated query logic.</li>
     * </ol>
     */
    @Test
    public void testCreatingPrototypeBeans() {
        String[] names = ctx.getBeanNamesForType(QueryLogic.class);
        for (String name : names) {
            QueryLogic<?> ql = ctx.getBean(name, QueryLogic.class);
            if (ql.getResponseObjectFactory() == null) {
                log.error("response object factory is null for " + name + " and " + ql + " named " + ql.getLogicName() + " and " + ql.getClass());
            }
            assertNotNull(ql.getResponseObjectFactory());
            log.debug("got " + ql);
        }
    }

    private static final SSLStores mockSSLStores = mock(SSLStores.class);
    private static final DatawavePrincipal mockDatawavePrincipal = mock(DatawavePrincipal.class);
    private static final RemoteEdgeDictionary mockRemoteEdgeDictionary = mock(RemoteEdgeDictionary.class);

    public static class Producer {
        @Produces
        public static SSLStores produceSSLStores() {
            return mockSSLStores;
        }

        @Produces
        @CallerPrincipal
        public static DatawavePrincipal produceDatawavePrincipal() {
            return mockDatawavePrincipal;
        }

        @Produces
        public static RemoteEdgeDictionary produceRemoteEdgeDictionary() {
            return mockRemoteEdgeDictionary;
        }
    }
}
