package datawave.core.common.zookeeper;

import java.io.IOException;
import java.util.Map;

import com.fasterxml.jackson.core.format.DataFormatDetector;
import com.fasterxml.jackson.core.format.DataFormatMatcher;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

/**
 * Deserializes instances of a class from XML, JSON, or YAML content, detecting the format from the content.
 */
class PojoDeserializer<T> {

    private static final JsonMapper jsonMapper = new JsonMapper();
    private static final XmlMapper xmlMapper = new XmlMapper();
    private static final YAMLMapper yamlMapper = new YAMLMapper();

    /**
     * Map of format names to the mappers.
     */
    // @formatter:off
    private static final Map<String,ObjectMapper> formatToMapper = Map.of(
                    jsonMapper.getFactory().getFormatName(), jsonMapper,
                    xmlMapper.getFactory().getFormatName(), xmlMapper,
                    yamlMapper.getFactory().getFormatName(), yamlMapper
    );
    // @formatter:on

    /**
     * Helper class to detect the format of content.
     */
    private static final DataFormatDetector formatDetector = new DataFormatDetector(jsonMapper.getFactory(), xmlMapper.getFactory(), yamlMapper.getFactory());

    private final Class<T> pojoClass;

    PojoDeserializer(Class<T> pojoClass) {
        this.pojoClass = pojoClass;
    }

    /**
     * Deserialize an instance of the class from the given content.
     *
     * @param contents
     *            the content
     * @return the deserialized instance
     * @throws UnsupportedFormatException
     *             if the content could not be detected as XML, JSON, or YAML
     * @throws IOException
     *             if the content could not be deserialized
     */
    T deserialize(byte[] contents) throws IOException {
        DataFormatMatcher format = formatDetector.findFormat(contents);
        if (!format.hasMatch()) {
            throw new UnsupportedFormatException();
        }
        return formatToMapper.get(format.getMatch().getFormatName()).readValue(contents, pojoClass);
    }

    /**
     * Thrown when content could not be detected as XML, JSON, or YAML.
     */
    static class UnsupportedFormatException extends IOException {
        private static final long serialVersionUID = 1L;

        UnsupportedFormatException() {
            super("Content must be XML, JSON, or YAML");
        }
    }
}
