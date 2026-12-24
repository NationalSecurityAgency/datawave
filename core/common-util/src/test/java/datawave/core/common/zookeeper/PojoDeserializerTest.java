package datawave.core.common.zookeeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;

import datawave.core.common.zookeeper.ZkPojoPublisherImplTest.TestPojo;

public class PojoDeserializerTest {

    private final PojoDeserializer<TestPojo> deserializer = new PojoDeserializer<>(TestPojo.class);

    @DisplayName("Deserializes a valid")
    @ParameterizedTest(name = "{0} file")
    @ValueSource(strings = {"valid.json", "valid.xml", "valid.yaml"})
    void validFormats(String file) throws Exception {
        TestPojo pojo = deserializer.deserialize(readResource(file));

        assertThat(pojo.getName()).isEqualTo("Test");
        assertThat(pojo.getNum()).isEqualTo(10);
    }

    @DisplayName("Throws an UnsupportedFormatException when the content is not XML, JSON, or YAML")
    @Test
    void unsupportedFormat() throws Exception {
        byte[] contents = readResource("unsupported_format.toml");
        assertThatThrownBy(() -> deserializer.deserialize(contents)).isInstanceOf(PojoDeserializer.UnsupportedFormatException.class)
                        .hasMessage("Content must be XML, JSON, or YAML");
    }

    @DisplayName("Throws an UnsupportedFormatException when the content is empty")
    @Test
    void emptyContent() {
        assertThatThrownBy(() -> deserializer.deserialize(new byte[0])).isInstanceOf(PojoDeserializer.UnsupportedFormatException.class);
    }

    @DisplayName("Throws an exception when the content cannot be deserialized as an instance of the class")
    @Test
    void notAnInstanceOfClass() throws Exception {
        byte[] contents = readResource("non_test_pojo.json");
        assertThatThrownBy(() -> deserializer.deserialize(contents)).isInstanceOf(UnrecognizedPropertyException.class)
                        .hasMessageContaining("Unrecognized field \"otherProperty\"");
    }

    @DisplayName("Throws an exception when the content is detected as JSON but is malformed")
    @Test
    void malformedJson() {
        byte[] contents = "{\"name\": \"Test\", \"num\": ".getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> deserializer.deserialize(contents)).isInstanceOf(JsonProcessingException.class)
                        .isNotInstanceOf(PojoDeserializer.UnsupportedFormatException.class);
    }

    private static byte[] readResource(String file) throws Exception {
        URL url = PojoDeserializerTest.class.getClassLoader().getResource("zkPojoPublisher/" + file);
        if (url == null) {
            throw new IOException("Resource not found: zkPojoPublisher/" + file);
        }
        return Files.readAllBytes(Paths.get(url.toURI()));
    }
}
