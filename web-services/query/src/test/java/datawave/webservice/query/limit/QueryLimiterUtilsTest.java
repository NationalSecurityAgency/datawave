package datawave.webservice.query.limit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

class QueryLimiterUtilsTest {

    @Nested
    @DisplayName("Method normalizeQueryId()")
    class NormalizeQueryId {

        /**
         * Verify that {@link QueryLimiterUtils#normalizeQueryId(String)} trims the query ID.
         */
        @Test
        void testNormalizeQueryId() {
            assertEquals("abc-123", QueryLimiterUtils.normalizeQueryId("abc-123"));
            assertEquals("abc-123", QueryLimiterUtils.normalizeQueryId("  abc-123\t"));
            // Case is preserved.
            assertEquals("ABC-123", QueryLimiterUtils.normalizeQueryId(" ABC-123 "));
        }

        /**
         * Verify that {@link QueryLimiterUtils#normalizeQueryId(String)} rejects null and blank query IDs.
         */
        @ParameterizedTest
        @NullAndEmptySource
        @ValueSource(strings = {"   ", "\t", "\n"})
        void testNormalizeQueryIdRejectsNullOrBlank(String queryId) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> QueryLimiterUtils.normalizeQueryId(queryId));
            assertEquals("queryId cannot be null or blank", e.getMessage());
        }
    }

    @Nested
    @DisplayName("Method normalizeUserDn()")
    class NormalizeUserDn {

        /**
         * Verify that {@link QueryLimiterUtils#normalizeUserDn(String)} trims and lower-cases the user DN.
         */
        @Test
        void testNormalizeUserDn() {
            assertEquals("cn=user", QueryLimiterUtils.normalizeUserDn("cn=user"));
            assertEquals("cn=user", QueryLimiterUtils.normalizeUserDn(" CN=User "));
            assertEquals("cn=user, ou=my department, o=org", QueryLimiterUtils.normalizeUserDn("\tCN=User, OU=My Department, O=Org\n"));
        }

        /**
         * Verify that {@link QueryLimiterUtils#normalizeUserDn(String)} rejects null and blank user DNs.
         */
        @ParameterizedTest
        @NullAndEmptySource
        @ValueSource(strings = {"   ", "\t", "\n"})
        void testNormalizeUserDnRejectsNullOrBlank(String userDn) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> QueryLimiterUtils.normalizeUserDn(userDn));
            assertEquals("userDn cannot be null or blank", e.getMessage());
        }
    }

    @Nested
    @DisplayName("Method normalizeSystem()")
    class NormalizeSystem {

        /**
         * Verify that {@link QueryLimiterUtils#normalizeSystem(String)} trims the system and preserves its case.
         */
        @Test
        void testNormalizeSystem() {
            assertEquals("System-01", QueryLimiterUtils.normalizeSystem("System-01"));
            assertEquals("System-01", QueryLimiterUtils.normalizeSystem(" System-01 "));
            assertEquals("System 01", QueryLimiterUtils.normalizeSystem("\tSystem 01\n"));
        }

        /**
         * Verify that {@link QueryLimiterUtils#normalizeSystem(String)} returns {@link QueryLimiterUtils#EMPTY_SYSTEM_FROM} for null and blank systems.
         */
        @ParameterizedTest
        @NullAndEmptySource
        @ValueSource(strings = {"   ", "\t", "\n"})
        void testNormalizeSystemDefaultsNullOrBlank(String system) {
            assertEquals(QueryLimiterUtils.EMPTY_SYSTEM_FROM, QueryLimiterUtils.normalizeSystem(system));
        }
    }

    @Nested
    @DisplayName("Method normalizeQueryLogic()")
    class NormalizeQueryLogic {

        /**
         * Verify that {@link QueryLimiterUtils#normalizeQueryLogic(String)} trims the query logic and preserves its case.
         */
        @Test
        void testNormalizeQueryLogic() {
            assertEquals("TLDQueryLogic", QueryLimiterUtils.normalizeQueryLogic("TLDQueryLogic"));
            assertEquals("TLDQueryLogic", QueryLimiterUtils.normalizeQueryLogic(" TLDQueryLogic "));
            assertEquals("TLDQueryLogic", QueryLimiterUtils.normalizeQueryLogic("\tTLDQueryLogic\n"));
        }

        /**
         * Verify that {@link QueryLimiterUtils#normalizeQueryLogic(String)} rejects null and blank query logics.
         */
        @ParameterizedTest
        @NullAndEmptySource
        @ValueSource(strings = {"   ", "\t", "\n"})
        void testNormalizeQueryLogicRejectsNullOrBlank(String queryLogic) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> QueryLimiterUtils.normalizeQueryLogic(queryLogic));
            assertEquals("queryLogic cannot be null or blank", e.getMessage());
        }
    }

    @Nested
    @DisplayName("Field wildcardOnlyPattern")
    class WildcardOnlyPattern {

        /**
         * Verify that {@link QueryLimiterUtils#wildcardOnlyPattern} matches patterns that consist solely of a wildcard.
         */
        @ParameterizedTest
        @ValueSource(strings = {"*", ".*", ".*.*", ".*.*.*"})
        void testWildcardOnlyPatternMatches(String pattern) {
            assertTrue(QueryLimiterUtils.wildcardOnlyPattern.matcher(pattern).matches());
        }

        /**
         * Verify that {@link QueryLimiterUtils#wildcardOnlyPattern} does not match patterns that are not solely a wildcard.
         */
        @ParameterizedTest
        @ValueSource(strings = {"", "**", "*.*", ".", ".*.", "a*", ".*a", "a.*", " * ", "TLDQueryLogic"})
        void testWildcardOnlyPatternDoesNotMatch(String pattern) {
            assertFalse(QueryLimiterUtils.wildcardOnlyPattern.matcher(pattern).matches());
        }

        /**
         * Verify that {@link QueryLimiterUtils#SIMPLE_WILDCARD} is matched by {@link QueryLimiterUtils#wildcardOnlyPattern}.
         */
        @Test
        void testSimpleWildcardMatchesWildcardOnlyPattern() {
            assertTrue(QueryLimiterUtils.wildcardOnlyPattern.matcher(QueryLimiterUtils.SIMPLE_WILDCARD).matches());
        }
    }

    @Nested
    @DisplayName("Method QueryLimiterUtils()")
    class PrivateConstructor {

        /**
         * Verify that {@link QueryLimiterUtils} cannot be instantiated, even reflectively.
         */
        @Test
        void testConstructorThrows() throws NoSuchMethodException {
            Constructor<QueryLimiterUtils> constructor = QueryLimiterUtils.class.getDeclaredConstructor();
            constructor.setAccessible(true);
            InvocationTargetException e = assertThrows(InvocationTargetException.class, constructor::newInstance);
            assertInstanceOf(UnsupportedOperationException.class, e.getCause());
        }
    }
}
