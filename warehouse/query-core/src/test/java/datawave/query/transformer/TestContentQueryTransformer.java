package datawave.query.transformer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.mockito.Mockito.mock;

import java.io.StringReader;
import java.io.StringWriter;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import java.util.Map;

import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

import com.fasterxml.jackson.annotation.JsonInclude.Include;
import com.fasterxml.jackson.databind.AnnotationIntrospector;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.introspect.JacksonAnnotationIntrospector;
import com.fasterxml.jackson.module.jakarta.xmlbind.JakartaXmlBindAnnotationIntrospector;

import datawave.core.query.result.event.DefaultResponseObjectFactory;
import datawave.marking.MarkingFunctions;
import datawave.microservice.query.QueryImpl;
import datawave.webservice.query.result.event.EventBase;
import datawave.webservice.query.result.event.FieldBase;
import datawave.webservice.result.EventQueryResponseBase;
import jakarta.xml.bind.JAXBContext;

class TestContentQueryTransformer {

    private static final String CONTENT = "document content";
    private static final String IDENTIFIER = "ID:123";

    @Test
    void reportsMalformedIdentifierTermWithoutEchoingTheQuery() {
        QueryImpl query = new QueryImpl();
        query.setQuery("DOCUMENT:row/datatype/uid DOCUMENT:malformed!identifier");

        assertThatIllegalArgumentException().isThrownBy(() -> ContentQueryTransformer.extractMetadadaIdMap(query))
                        .withMessage("Each space-delimited term should be of the form 'DOCUMENT:shardId/datatype/eventUID!optionalIdentifier'.");
    }

    @ParameterizedTest
    @CsvSource({"false, false, B&A, A&B", "false, true, B&A, A&B", "true, false, B&A, A&B", "true, true, B&A, A&B", "false, false, '', ''",
            "false, true, '', ''", "true, false, '', ''", "true, true, '', ''"})
    void populatesFieldVisibilityInResponseOutput(boolean decodeView, boolean includeIdentifier, String visibility, String expectedVisibility)
                    throws Exception {
        EventQueryResponseBase response = transform(decodeView, includeIdentifier, visibility, new MarkingFunctions.Default());
        EventBase<?,?> event = response.getEvents().get(0);

        assertThat(event.getFields()).hasSize(includeIdentifier ? 2 : 1).allSatisfy(field -> {
            assertThat(field.getColumnVisibility()).isEqualTo(expectedVisibility);
            assertThat(field.getMarkings().toAccessExpression().getExpression()).isEqualTo(expectedVisibility);
        });

        FieldBase<?> contentField = event.getFields().get(0);
        assertThat(contentField.getName()).isEqualTo("CONTENT");
        if (decodeView) {
            assertThat(contentField.getValueOfTypedValue()).isEqualTo(CONTENT);
        } else {
            assertThat((byte[]) contentField.getValueOfTypedValue()).containsExactly(CONTENT.getBytes(StandardCharsets.UTF_8));
        }
        if (includeIdentifier) {
            FieldBase<?> identifierField = event.getFields().get(1);
            assertThat(identifierField.getName()).isEqualTo("IDENTIFIER");
            assertThat(identifierField.getValueOfTypedValue()).isEqualTo(IDENTIFIER);
        }

        assertResponseOutput(response, includeIdentifier ? 2 : 1, expectedVisibility);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesAbsentMarkings(boolean decodeView) {
        EventBase<?,?> event = transform(decodeView, true, "A", mock(MarkingFunctions.class)).getEvents().get(0);

        assertThat(event.getFields()).hasSize(2).allSatisfy(field -> {
            assertThat(field.getMarkings()).isNull();
            assertThat(field.getColumnVisibility()).isNull();
        });
    }

    private void assertResponseOutput(EventQueryResponseBase response, int expectedFieldCount, String expectedVisibility) throws Exception {
        // Match the REST response mapper's JAXB naming and annotation precedence.
        ObjectMapper mapper = new ObjectMapper();
        mapper.enable(MapperFeature.USE_WRAPPER_NAME_AS_PROPERTY_NAME);
        mapper.setAnnotationIntrospector(
                        AnnotationIntrospector.pair(new JacksonAnnotationIntrospector(), new JakartaXmlBindAnnotationIntrospector(mapper.getTypeFactory())));
        mapper.setSerializationInclusion(Include.NON_NULL);

        JsonNode jsonFields = mapper.readTree(mapper.writeValueAsString(response)).at("/Events/0/Fields");
        assertThat(jsonFields.isArray()).isTrue();
        assertThat(jsonFields.size()).isEqualTo(expectedFieldCount);
        for (JsonNode field : jsonFields) {
            assertThat(field.path("columnVisibility").textValue()).isEqualTo(expectedVisibility);
        }

        StringWriter xml = new StringWriter();
        JAXBContext.newInstance(response.getClass()).createMarshaller().marshal(response, xml);
        NodeList xmlVisibilities = (NodeList) XPathFactory.newInstance().newXPath().evaluate("//*[local-name()='Field']/@columnVisibility",
                        new InputSource(new StringReader(xml.toString())), XPathConstants.NODESET);
        assertThat(xmlVisibilities.getLength()).isEqualTo(expectedFieldCount);
        for (int i = 0; i < xmlVisibilities.getLength(); i++) {
            assertThat(xmlVisibilities.item(i).getNodeValue()).isEqualTo(expectedVisibility);
        }
    }

    private EventQueryResponseBase transform(boolean decodeView, boolean includeIdentifier, String visibility, MarkingFunctions<?> markingFunctions) {
        QueryImpl query = new QueryImpl();
        query.setQuery("DOCUMENT:20241218_0/samplecsv/1.2.3" + (includeIdentifier ? "!" + IDENTIFIER : ""));
        query.setQueryAuthorizations("A,B");
        ContentQueryTransformer transformer = new ContentQueryTransformer(query, markingFunctions, new DefaultResponseObjectFactory(), decodeView);

        Key key = new Key("20241218_0", "d", "samplecsv" + '\0' + "1.2.3" + '\0' + "CONTENT", visibility);
        Value value = new Value(Base64.getEncoder().encode(CONTENT.getBytes(StandardCharsets.UTF_8)));
        return (EventQueryResponseBase) transformer.createResponse(List.of(transformer.transform(Map.entry(key, value))));
    }
}
