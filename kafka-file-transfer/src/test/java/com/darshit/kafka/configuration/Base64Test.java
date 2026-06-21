package com.darshit.kafka.configuration;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class Base64Test {

    private final Base64 base64 = new Base64();

    @Test
    void encodeString_returnsBase64OfUtf8Bytes() {
        String encoded = base64.encode("hello");

        assertEquals(
                java.util.Base64.getEncoder().encodeToString("hello".getBytes()),
                encoded);
    }

    @Test
    void encodeBytes_returnsBase64() {
        byte[] input = {1, 2, 3, 4, 5};

        String encoded = base64.encode(input);

        assertEquals(java.util.Base64.getEncoder().encodeToString(input), encoded);
    }

    @Test
    void decodeToBytes_isInverseOfEncode() {
        byte[] original = "round-trip".getBytes(StandardCharsets.UTF_8);

        String encoded = base64.encode(original);
        byte[] decoded = base64.decodeToBytes(encoded);

        assertArrayEquals(original, decoded);
    }
}
