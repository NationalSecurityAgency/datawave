package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class PreparedResourceTest {

    private final List<String> released = new ArrayList<>();

    @BeforeEach
    void setUp() {
        released.clear();
    }

    @DisplayName("When the resource is created successfully")
    @Nested
    class CreatedTests {

        @DisplayName("take() returns the resource")
        @Test
        void takeReturnsResource() throws Exception {
            try (PreparedResource<String> prepared = prepare("source")) {
                assertThat(prepared.take()).isEqualTo("resource");
            }
        }

        @DisplayName("close() releases the resource if it was not taken")
        @Test
        void closeReleasesUntakenResource() {
            PreparedResource<String> prepared = prepare("source");

            prepared.close();

            assertThat(released).containsExactly("resource");
        }

        @DisplayName("close() does not release the resource if it was taken")
        @Test
        void closeDoesNotReleaseTakenResource() throws Exception {
            PreparedResource<String> prepared = prepare("source");
            prepared.take();

            prepared.close();

            assertThat(released).isEmpty();
        }

        @DisplayName("close() releases an untaken resource when used in try-with-resources")
        @Test
        void tryWithResources() {
            try (PreparedResource<String> prepared = prepare("source")) {
                assertThat(prepared).isNotNull();
            }

            assertThat(released).containsExactly("resource");
        }

        @DisplayName("peek() returns the resource without taking it")
        @Test
        void peekDoesNotTakeResource() {
            PreparedResource<String> prepared = prepare("source");

            assertThat(prepared.peek()).isEqualTo("resource");
            prepared.close();

            assertThat(released).containsExactly("resource");
        }
    }

    @DisplayName("When creating the resource fails")
    @Nested
    class FailedTests {

        @DisplayName("of() does not throw, and take() throws the error")
        @Test
        void takeThrowsError() {
            Exception error = new IllegalStateException("cannot create");
            try (PreparedResource<String> prepared = PreparedResource.of("source", () -> {
                throw error;
            }, released::add)) {
                assertThatThrownBy(prepared::take).isSameAs(error);
            }
        }

        @DisplayName("close() releases nothing")
        @Test
        void closeReleasesNothing() {
            PreparedResource<String> prepared = PreparedResource.of("source", () -> {
                throw new IllegalStateException("cannot create");
            }, released::add);

            prepared.close();

            assertThat(released).isEmpty();
        }

        @DisplayName("peek() returns null")
        @Test
        void peekReturnsNull() {
            try (PreparedResource<String> prepared = PreparedResource.of("source", () -> {
                throw new IllegalStateException("cannot create");
            }, released::add)) {
                assertThat(prepared.peek()).isNull();
            }
        }
    }

    @DisplayName("Method isFor()")
    @Nested
    class IsForTests {

        @DisplayName("compares the source by equality")
        @Test
        void comparesByEquality() {
            try (PreparedResource<String> prepared = prepare("source")) {

                assertThat(prepared.isFor("source")).isTrue();
                assertThat(prepared.isFor("other")).isFalse();
                assertThat(prepared.isFor(null)).isFalse();
            }
        }

        @DisplayName("matches a null source only with null")
        @Test
        void matchesNullSourceOnlyWithNull() {
            try (PreparedResource<String> prepared = prepare(null)) {
                assertThat(prepared.isFor(null)).isTrue();
                assertThat(prepared.isFor("source")).isFalse();
            }
        }
    }

    private PreparedResource<String> prepare(Object source) {
        return PreparedResource.of(source, () -> "resource", released::add);
    }
}
