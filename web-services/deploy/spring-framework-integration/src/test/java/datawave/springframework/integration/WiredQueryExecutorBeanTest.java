package datawave.springframework.integration;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.curator.test.TestingServer;
import org.apache.log4j.Logger;
import org.jboss.arquillian.container.test.api.Deployer;
import org.jboss.arquillian.container.test.api.Deployment;
import org.jboss.arquillian.container.test.api.OperateOnDeployment;
import org.jboss.arquillian.junit5.ArquillianExtension;
import org.jboss.arquillian.test.api.ArquillianResource;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.asset.EmptyAsset;
import org.jboss.shrinkwrap.api.spec.WebArchive;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.BeanFactoryUtils;
import org.springframework.context.ApplicationContext;
import org.springframework.context.support.ClassPathXmlApplicationContext;

import datawave.configuration.spring.SpringCDIExtension;
import datawave.marking.SecurityMarkingProducer;
import datawave.microservice.query.DefaultQueryParameters;
import datawave.microservice.querymetric.QueryMetricFactoryImpl;
import datawave.security.cache.CredentialsCacheBean;
import datawave.security.cache.ElytronCacheManagerImpl;
import datawave.security.user.UserOperationsBean;

@ExtendWith(ArquillianExtension.class)
@TestMethodOrder(MethodOrderer.MethodName.class)
public class WiredQueryExecutorBeanTest {

    private static final Logger log = Logger.getLogger(WiredQueryExecutorBeanTest.class);

    @ArquillianResource
    private Deployer deployer;

    private static final String COMPILED_PROPERTIES = "DEPLOYMENT_COMPILED_PROPERTIES";

    private static final Map<String,Map<String,Object>> SNAPSHOTS = new ConcurrentHashMap<>();
    private static final ConcurrentMap<String,Boolean> DEPLOYED = new ConcurrentHashMap<>();
    // @formatter:off
    private static final List<ContextConfig> CONTEXT_CONFIGS = List.of(
            new ContextConfig("DEV", "dev", "query,dev,federation")
    );
    // @formatter:on
    private static TestingServer zookeeperServer;
    private static Deployer deploymentDeployer;

    @Deployment(name = COMPILED_PROPERTIES, managed = false)
    public static WebArchive createDeploymentWebArchive() {
        // @formatter:off
        return ShrinkWrap.create(WebArchive.class)
                .addPackages(true,
                        "datawave.configuration",
                        "datawave.core.query",
                        "datawave.data.type",
                        "datawave.microservice.query.logic.config",
                        "datawave.query",
                        "datawave.springframework.integration",
                        "datawave.webservice",
                        "io.astefanutti.metrics.cdi",
                        "org.apache.deltaspike"
                )
                .deletePackage("datawave.webservice.common.connection")
                // add discrete classes that are not in the above packages because bean discovery
                // in the CDI deployment is handled differently than when Wildfly is run. We do not
                // want all of the classes from the packages of the classes below to be created as CDI beans.
                .addClasses(
                        SecurityMarkingProducer.class,
                        QueryMetricFactoryImpl.class,
                        UserOperationsBean.class,
                        CredentialsCacheBean.class,
                        DefaultQueryParameters.class,
                        ElytronCacheManagerImpl.class
                )
                .addAsManifestResource(EmptyAsset.INSTANCE, "beans.xml");
        // @formatter:on
    }

    @BeforeAll
    public static void beforeClass() throws Exception {
        // Start a Zookeeper server for the duration of the tests. This is required for the AccumuloTableCache
        // SharedCacheCoordinator which is enabled in default.properties.
        zookeeperServer = new TestingServer(2181, true);
    }

    @BeforeEach
    public void beforeTest() {
        // deployer is injected per-test, but we want to clean up after all tests
        // have run, so we will save the first injected deployer for use in @AfterAll
        if (deploymentDeployer == null) {
            deploymentDeployer = deployer;
        }
    }

    @AfterAll
    public static void undeployArchives() throws IOException {
        try {
            if (deploymentDeployer != null) {
                if (!Boolean.TRUE.equals(DEPLOYED.get(COMPILED_PROPERTIES))) {
                    return;
                }
                try {
                    deploymentDeployer.undeploy(COMPILED_PROPERTIES);
                } catch (RuntimeException e) {
                    log.warn(String.format("Ignoring %s undeploy failure during teardown: %s", COMPILED_PROPERTIES, e.getMessage()));
                } finally {
                    DEPLOYED.put(COMPILED_PROPERTIES, false);
                }
            }
        } finally {
            if (zookeeperServer != null) {
                zookeeperServer.close();
            }
        }
    }

    /*
     * Deploy the WebArchive using the first context configuration's compiled properties to verify that the CDI beans required for created SpringBeans get
     * properly injected into those beans. We can then use the BeanManager from this deployment to satisfy injection for all contexts in the subsequent Spring
     * contexts.
     */
    @Test
    @OperateOnDeployment(COMPILED_PROPERTIES)
    public void test01DeployWebArchive() throws IOException {
        System.setProperty("cdi.bean.context", "springFrameworkBeanRefContext.xml");
        System.setProperty("dw.metadatahelper.all.auths", "A,B,C,D");
        deployer.deploy(COMPILED_PROPERTIES);
    }

    @Test
    @OperateOnDeployment(COMPILED_PROPERTIES)
    public void test02CreateContextsUsingCompiledProperties() throws IOException {
        System.setProperty("cdi.bean.context", "springFrameworkBeanRefContext.xml");
        System.setProperty("dw.metadatahelper.all.auths", "A,B,C,D");
        ClassPathXmlApplicationContext context = SpringCDIExtension.createApplicationContext();
        // snapshot the beans that we want to compare between the two deployments
        // this can be removed or modified when compile time properties are no longer used
        SNAPSHOTS.put("COMPILED_PROPERTIES", snapshotContext(context));
    }

    private static Map<String,Object> snapshotContext(ApplicationContext context) {
        Map<String,Object> snapshot = new TreeMap<>();
        Arrays.stream(BeanFactoryUtils.beanNamesIncludingAncestors(context)).forEach(name -> {
            Class<?> type = context.getType(name);
            if (type == null || type.getCanonicalName() == null) {
                return;
            }
            // if (!shouldInspectBean(name, type)) {
            // return;
            // }
            try {
                snapshot.put(name, context.getBean(name));
            } catch (Exception e) {
                log.warn("Unable to obtain bean " + name + " of type " + type.getCanonicalName(), e);
            }
        });
        return snapshot;
    }

    private static boolean shouldInspectBean(String beanName, Class<?> beanType) {
        String typeName = beanType.getCanonicalName();
        if (typeName == null) {
            return false;
        }

        if (!typeName.startsWith("datawave")) {
            return false;
        }

        if (typeName.contains("MetadataHelper") || typeName.contains("TypeMetadata")) {
            return false;
        }

        // @formatter:off
        List<String> ignoredBeanNames = Arrays.asList(
                "stringToTypeConverter",
                "springCDIExtension",
                "springApplicationArguments",
                "springBootLog.*",
                "org.springframework.*",
                "spring.cloud.*",
                "InternalQuery.*",
                "internalQuery.*",
                "bootstrap.*",
                "DefaultUUIDQueryLogics",
                "MyRemoteUserOps",
                "dateIndexHelper",
                "wiredQueryModelProvider",
                "sslStoresBuilder.*",
                "proxiedUserDetailsSupplier",
                "serverPrincipalProducer",
                "injectCDIBeanPostProcessor",
                "accumuloTableCache.*"
        );
        // @formatter:on
        for (String ignored : ignoredBeanNames) {
            if (beanName.matches(ignored)) {
                return false;
            }
        }
        return true;
    }

    private static class ContextConfig {
        private final String name;
        private final String compileContext;
        private final String activeProfiles;

        public ContextConfig(String name, String compileContext, String activeProfiles) {
            this.name = name;
            this.compileContext = compileContext;
            this.activeProfiles = activeProfiles;
        }

        public String getName() {
            return name;
        }

        public String getCompileContext() {
            return compileContext;
        }

        public String getActiveProfiles() {
            return activeProfiles;
        }
    }
}
