package com.darshit.kafka;

import org.junit.jupiter.api.Test;

import static com.darshit.kafka.Constants.CHUNK_INDEX;
import static com.darshit.kafka.Constants.ENCODED_IV_KEY;
import static com.darshit.kafka.Constants.ENCODE_AES_KEY;
import static com.darshit.kafka.Constants.FILE_ID;
import static com.darshit.kafka.Constants.FILE_NAME;
import static com.darshit.kafka.Constants.TOTAL_CHUNK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class ConstantsTest {

    @Test
    void headerKeysHaveExpectedValues() {
        assertEquals("FILE_ID", FILE_ID);
        assertEquals("CHUNK_INDEX", CHUNK_INDEX);
        assertEquals("TOTAL_CHUNK", TOTAL_CHUNK);
        assertEquals("FILE_NAME", FILE_NAME);
        assertEquals("ENCODE_AES_KEY", ENCODE_AES_KEY);
        assertEquals("ENCODED_IV_KEY", ENCODED_IV_KEY);
    }

    @Test
    void classCanBeInstantiated() {
        assertNotNull(new Constants());
    }
}
