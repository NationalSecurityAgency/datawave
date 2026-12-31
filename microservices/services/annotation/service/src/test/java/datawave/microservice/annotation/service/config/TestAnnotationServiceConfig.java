package datawave.microservice.annotation.service.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.function.UnaryOperator;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.core.env.PropertySource;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.annotation.data.transform.DefaultTimestampTransformer;
import datawave.annotation.data.transform.DefaultVisibilityTransformer;
import datawave.annotation.data.transform.TimestampTransformer;
import datawave.annotation.data.transform.VisibilityTransformer;
import datawave.core.common.connection.AccumuloConnectionFactory;
import datawave.microservice.annotation.config.AnnotationRole;
import datawave.microservice.annotation.service.AnnotationControllerV1;
import datawave.microservice.annotation.util.lookup.service.LookupService;

class TestAnnotationServiceConfig {
    // @formatter:off
    private final ApplicationContextRunner configurationRunner = new ApplicationContextRunner()
                    .withUserConfiguration(AnnotationServiceConfig.class);

    private final ApplicationContextRunner controllerRunner = configurationRunner
                    .withUserConfiguration(AnnotationControllerV1.class)
                    .withBean(AccumuloConnectionFactory.class, () -> mock(AccumuloConnectionFactory.class))
                    .withBean(LookupService.class, () -> mock(LookupService.class))
                    .withBean(TimestampTransformer.class, DefaultTimestampTransformer::new)
                    .withBean(VisibilityTransformer.class, DefaultVisibilityTransformer::new);
    // @formatter:on

    @ParameterizedTest
    @EnumSource(value = AnnotationRole.class, names = {"API", "COMBINED"})
    @SuppressWarnings("unchecked")
    void enabledPropertyInjectsAnIdentityRewriter(AnnotationRole role) {
        // @formatter:off
        controllerRunner
                        .withPropertyValues(
                                        "spring.profiles.active=" + role.profile(),
                                        "annotation.enable-noop-response-rewriter=true")
                        .run(context -> {
                            assertThat(context)
                                            .hasNotFailed()
                                            .hasSingleBean(AnnotationControllerV1.class)
                                            .hasBean("annotationResponseRewriter");
                            assertThat(context.getBean(AnnotationProperties.class).isEnableNoopResponseRewriter()).isTrue();
                            UnaryOperator<ResponseEntity<?>> rewriter = (UnaryOperator<ResponseEntity<?>>) ReflectionTestUtils
                                            .getField(context.getBean(AnnotationControllerV1.class), "annotationResponseRewriter");
                            assertThat(rewriter)
                                            .isInstanceOf(AnnotationServiceConfig.NoopResponseRewriter.class)
                                            .isSameAs(context.getBean("annotationResponseRewriter"));
                            ResponseEntity<?> response = ResponseEntity
                                            .ok()
                                            .contentType(MediaType.APPLICATION_JSON)
                                            .header("X-Test", "unchanged")
                                            .body(Map.of("message", "unchanged"));

                            assertThat(rewriter.apply(response)).isSameAs(response);
                        });
        // @formatter:on
    }

    @ParameterizedTest
    @EnumSource(AnnotationRole.class)
    void composeConfigurationEnablesNoOpOnlyForApiRoles(AnnotationRole role) throws IOException {
        Path composeConfig = Path.of(System.getProperty("basedir")).resolve("../../../../docker/config/application-compose.yml");
        PropertySource<?> composeProperties = new YamlPropertySourceLoader().load("compose", new FileSystemResource(composeConfig)).get(0);
        // @formatter:off
        controllerRunner
                        .withPropertyValues("spring.profiles.active=" + role.profile() + ",consul,compose,remoteauth,log-disabled")
                        .withInitializer(context -> context.getEnvironment().getPropertySources().addLast(composeProperties))
                        .run(context -> {
                            assertThat(context).hasNotFailed();
                            if (role == AnnotationRole.WRITER) {
                                assertThat(context)
                                                .doesNotHaveBean(AnnotationControllerV1.class)
                                                .doesNotHaveBean("annotationResponseRewriter");
                            } else {
                                assertThat(context)
                                                .hasSingleBean(AnnotationControllerV1.class)
                                                .hasBean("annotationResponseRewriter");
                                assertThat(context.getBean(AnnotationProperties.class).isEnableNoopResponseRewriter()).isTrue();
                            }
                        });
        // @formatter:on
    }

    @ParameterizedTest
    @EnumSource(AnnotationRole.class)
    void noOpRewriterIsAbsentByDefault(AnnotationRole role) {
        // @formatter:off
        configurationRunner
                        .withPropertyValues("spring.profiles.active=" + role.profile())
                        .run(context -> assertThat(context)
                                        .hasNotFailed()
                                        .doesNotHaveBean("annotationResponseRewriter"));
        // @formatter:on
    }

    @ParameterizedTest
    @CsvSource({"api,", "api,false", "combined,", "combined,false"})
    void disabledOrMissingPropertyRequiresAnExplicitRewriter(String role, String enabled) {
        ApplicationContextRunner runner = controllerRunner.withPropertyValues("spring.profiles.active=" + role);
        if (enabled != null) {
            runner = runner.withPropertyValues("annotation.enable-noop-response-rewriter=" + enabled);
        }
        // @formatter:off
        runner
                        .run(context -> {
                            assertThat(context).hasFailed();
                            assertThat(context.getStartupFailure())
                                            .hasRootCauseInstanceOf(IllegalStateException.class)
                                            .hasRootCauseMessage("An annotationResponseRewriter bean must be configured");
                        });
        // @formatter:on
    }
}
