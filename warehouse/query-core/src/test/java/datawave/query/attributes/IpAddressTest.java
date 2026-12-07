package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Collections;

import org.apache.accumulo.core.data.Key;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

import datawave.data.normalizer.IpAddressNormalizer;

public class IpAddressTest extends AttributeTest {

    // @formatter:off
    private static final String[] VALID_ADDRESSES = {
            // IPv4 boundaries and common address ranges.
            "0.0.0.0",
            "1.2.3.4",
            "10.0.0.1",
            "127.0.0.1",
            "169.254.1.1",
            "172.16.0.1",
            "192.0.2.128",
            "192.168.1.1",
            "224.0.0.1",
            "239.255.255.255",
            "255.255.255.255",
            // Alternative IPv4 representations accepted by the parser.
            "000.000.000.000",
            "001.002.003.004",
            "192.168.001.010",
            "2130706433",
            "0x7f000001",
            "256.0.0.1", // Octal fallback: 174.0.0.1.
            // Compressed, expanded, mixed-case, and IPv4-mapped IPv6.
            "::",
            "::1",
            "2001:db8::",
            "2001:db8::1",
            "2001:db8:0:1::1",
            "2001:db8:1:2:3:4:5:6",
            "2001:0db8:0001:0002:0003:0004:0005:0006",
            "2001:DB8:ABCD:EF01:2345:6789:ABCD:EF01",
            "fe80::1",
            "ff02::1",
            "::ffff:c000:280",
            "::ffff:192.0.2.128",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"
    };

    private static final String[] INVALID_ADDRESSES = {
            "",
            " ",
            "not-an-ip",
            "1.2.3",
            "1.2.3.4.5",
            "1000.0.0.1",
            "999.999.999.999",
            "-1.2.3.4",
            "192.0.2.1/24",
            "2001:db8::gggg",
            "2001:db8:0:0:0:0:0:10000",
            "1:2:3:4:5:6:7:8:9",
            "fe80::1%eth0",
            "[2001:db8::1]"
    };
    // @formatter:on

    @ParameterizedTest
    @FieldSource("VALID_ADDRESSES")
    public void preserveParsedAndNormalizedValues(String input) {
        Key metadata = new Key("shard", "datatype\0uid", "field", "A&B", 123456789L);
        String expected = new IpAddressNormalizer().normalize(input);
        for (boolean toKeep : new boolean[] {false, true}) {
            IpAddress original = new IpAddress(input, metadata, toKeep);
            for (Attribute<?> attribute : new Attribute<?>[] {original, original.copy(), serialize(original), serializeKryo(original)}) {
                assertEquals(original.getData(), attribute.getData());
                assertEquals(expected, attribute.visit(Collections.singleton("IP"), null).iterator().next().getNormalizedValue());
                assertEquals(original.getColumnVisibility(), attribute.getColumnVisibility());
                assertEquals(original.getTimestamp(), attribute.getTimestamp());
                assertEquals(toKeep, attribute.isToKeep());
            }
        }
    }

    @ParameterizedTest
    @FieldSource("INVALID_ADDRESSES")
    public void rejectInvalidAddresses(String input) {
        assertThrows(IllegalArgumentException.class, () -> new IpAddress(input, null, true));
    }

    @Test
    public void validateSerializationOfToKeepFlag() {
        String value = "127.0.0.1";
        Key docKey = new Key("shard", "datatype\0uid");

        IpAddress attr = new IpAddress(value, docKey, false);
        testToKeep(attr, false);

        attr = new IpAddress(value, docKey, true);
        testToKeep(attr, true);
    }
}
