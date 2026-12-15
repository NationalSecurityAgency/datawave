package datawave.microservice.annotation.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.util.concurrent.ExecutorService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.beans.factory.NoUniqueBeanDefinitionException;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.annotation.data.transform.DefaultTimestampTransformer;
import datawave.annotation.data.transform.DefaultVisibilityTransformer;
import datawave.annotation.data.transform.TimestampTransformer;
import datawave.annotation.data.transform.VisibilityTransformer;
import datawave.core.common.connection.AccumuloConnectionFactory;
import datawave.microservice.annotation.common.AnnotationSupplier;
import datawave.microservice.annotation.config.AnnotationRole;
import datawave.microservice.annotation.service.config.AnnotationProperties;
import datawave.microservice.annotation.util.lookup.service.LookupService;
import datawave.microservice.rest.response.ResponseRewriter;

class AnnotationControllerV1ResponseRewriterContextTest {
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner().withUserConfiguration(ControllerBeanConfiguration.class);

    @Test
    void controllerStartsWithoutAnOptionalRewriter() {
        contextRunner.run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(ReflectionTestUtils.getField(context.getBean("annotationController"), "annotationResponseRewriter")).isNull();
        });
    }

    @Test
    void controllerReceivesTheQualifiedRewriterBean() {
        contextRunner.withUserConfiguration(SingleRewriterConfiguration.class).run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(ReflectionTestUtils.getField(context.getBean("annotationController"), "annotationResponseRewriter"))
                            .isSameAs(context.getBean("responseRewriter"));
        });
    }

    @Test
    void multipleQualifiedRewritersFailStartup() {
        contextRunner.withUserConfiguration(MultipleRewritersConfiguration.class).run(context -> {
            assertThat(context).hasFailed();
            assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(NoUniqueBeanDefinitionException.class);
        });
    }

    @ParameterizedTest
    @EnumSource(AnnotationRole.class)
    void controllerExistsOnlyInApiAndCombinedRoles(AnnotationRole role) {
        new ApplicationContextRunner().withUserConfiguration(RoleConfiguration.class).withPropertyValues("spring.profiles.active=" + role.profile())
                        .run(context -> {
                            assertThat(context).hasNotFailed();
                            assertThat(context.getBeansOfType(AnnotationControllerV1.class)).hasSize(role == AnnotationRole.WRITER ? 0 : 1);
                        });
    }

    @Configuration(proxyBeanMethods = false)
    static class ControllerBeanConfiguration {
        @Bean
        AnnotationControllerV1 annotationController() {
            AnnotationProperties properties = new AnnotationProperties();
            return new AnnotationControllerV1(mock(AccumuloConnectionFactory.class), mock(LookupService.class), properties, new DefaultTimestampTransformer(),
                            new DefaultVisibilityTransformer(), new AnnotationPublisher(new AnnotationSupplier(), properties, null),
                            mock(ExecutorService.class));
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class SingleRewriterConfiguration {
        @Bean
        @Qualifier("annotationResponseRewriter")
        ResponseRewriter responseRewriter() {
            return (response, context) -> response;
        }
    }

    @Configuration(proxyBeanMethods = false)
    static class MultipleRewritersConfiguration {
        @Bean
        @Qualifier("annotationResponseRewriter")
        ResponseRewriter firstResponseRewriter() {
            return (response, context) -> response;
        }

        @Bean
        @Qualifier("annotationResponseRewriter")
        ResponseRewriter secondResponseRewriter() {
            return (response, context) -> response;
        }
    }

    @Configuration(proxyBeanMethods = false)
    @Import(AnnotationControllerV1.class)
    static class RoleConfiguration {
        @Bean
        AccumuloConnectionFactory accumuloConnectionFactory() {
            return mock(AccumuloConnectionFactory.class);
        }

        @Bean
        LookupService lookupService() {
            return mock(LookupService.class);
        }

        @Bean
        AnnotationProperties annotationProperties() {
            return new AnnotationProperties();
        }

        @Bean
        TimestampTransformer timestampTransformer() {
            return new DefaultTimestampTransformer();
        }

        @Bean
        VisibilityTransformer visibilityTransformer() {
            return new DefaultVisibilityTransformer();
        }

        @Bean
        AnnotationPublisher annotationPublisher(AnnotationProperties properties) {
            return new AnnotationPublisher(new AnnotationSupplier(), properties, null);
        }

        @Bean
        ExecutorService executorService() {
            return mock(ExecutorService.class);
        }
    }
}
