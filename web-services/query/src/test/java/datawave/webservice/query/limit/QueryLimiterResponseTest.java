package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class QueryLimiterResponseTest {

    @Test
    void legacyFactoryAndConstructorRetainOriginalErrorCode() {
        String message = "Limit reached";
        QueryLimiterResponse factoryResponse = QueryLimiterResponse.metLimit(message);
        QueryLimiterResponse constructorResponse = new QueryLimiterResponse(true, message);

        assertThat(factoryResponse).isEqualTo(constructorResponse);
        assertThat(constructorResponse.metLimit()).isTrue();
        assertThat(constructorResponse.getMessage()).isEqualTo(message);
        assertThat(constructorResponse.getLimitOwner().getErrorCode().getErrorCode()).isEqualTo("412-20");
        assertThat(QueryLimiterResponse.metLimit(message, null)).isEqualTo(constructorResponse);
    }

    @Test
    void legacyConstructorCanStillReportNoLimitMet() {
        QueryLimiterResponse response = new QueryLimiterResponse(false, null);

        assertThat(response).isEqualTo(QueryLimiterResponse.hasNotMetLimit());
        assertThat(response.metLimit()).isFalse();
        assertThat(response.getLimitOwner()).isNull();
    }

    @Test
    void explicitSystemRejectionUsesSystemErrorCode() {
        QueryLimiterResponse response = QueryLimiterResponse.metLimit("System limit reached", LimitOwner.SYSTEM);

        assertThat(response.metLimit()).isTrue();
        assertThat(response.getLimitOwner().getErrorCode().getErrorCode()).isEqualTo("412-22");
    }
}
