package com.darshit.kafka.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EncryptedChunkTest {

    @Test
    void allArgsConstructorAndGetters() {
        EncryptedChunk chunk = new EncryptedChunk("enc", 0, "aes", "iv","");

        assertEquals("enc", chunk.getEncryptedChunk());
        assertEquals("aes", chunk.getEncryptedAesKey());
        assertEquals("iv", chunk.getIv());
    }

    @Test
    void noArgsConstructorAndSetters() {
        EncryptedChunk chunk = new EncryptedChunk();
        assertNull(chunk.getEncryptedChunk());

        chunk.setEncryptedChunk("enc");
        chunk.setEncryptedAesKey("aes");
        chunk.setIv("iv");

        assertEquals("enc", chunk.getEncryptedChunk());
        assertEquals("aes", chunk.getEncryptedAesKey());
        assertEquals("iv", chunk.getIv());
    }

    @Test
    void equalsCoversReferenceNullAndTypeChecks() {
        EncryptedChunk base = new EncryptedChunk("enc", 0, "aes", "iv","");

        assertEquals(base, base);                 // same reference
        assertNotEquals(base, null);              // null
        assertNotEquals(base, "not-a-chunk");     // different type
    }

    @Test
    void equalsAndHashCodeForEqualObjects() {
        EncryptedChunk a = new EncryptedChunk("enc", 0, "aes", "iv","");
        EncryptedChunk b = new EncryptedChunk("enc", 0, "aes", "iv","");

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    void equalsForAllNullFields() {
        EncryptedChunk a = new EncryptedChunk(null, 0,  null, null, null);
        EncryptedChunk b = new EncryptedChunk(null, 0, null, null,null);

        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertNotEquals(a, new EncryptedChunk("enc", 0, "aes", "iv",""));
    }

    @Test
    void equalsDistinguishesEachField() {
        EncryptedChunk base = new EncryptedChunk("enc", 0, "aes", "iv","");

        assertNotEquals(base, new EncryptedChunk("other", 0, "aes", "iv",null));
        assertNotEquals(base, new EncryptedChunk("enc", 0, "other", "iv",null));
        assertNotEquals(base, new EncryptedChunk("enc", 0, "aes", "other",null));

        // this-field non-null vs other-field null (and the reverse) for each field
        assertNotEquals(base, new EncryptedChunk(null, 0, "aes", "iv",null));
        assertNotEquals(new EncryptedChunk(null, 0, "aes", "iv",null), base);
        assertNotEquals(base, new EncryptedChunk("enc", 0, null, "iv",null));
        assertNotEquals(new EncryptedChunk("enc", 0, null, "iv",null), base);
        assertNotEquals(base, new EncryptedChunk("enc", 0,"aes", null,null));
        assertNotEquals(new EncryptedChunk("enc", 0, "aes", null,null), base);
    }

    @Test
    void toStringContainsFieldValues() {
        assertTrue(new EncryptedChunk("enc", 0, "aes", "iv","").toString().contains("enc"));
    }
}

