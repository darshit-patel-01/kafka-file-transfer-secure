package com.darshit.kafka.model;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class TransferModelTest {

    @Test
    void allArgsConstructorAndGetters() {
        TransferModel model = new TransferModel("id-1", "file.pdf", 5, 2, "ZGF0YQ==");

        assertEquals("id-1", model.getFileId());
        assertEquals("file.pdf", model.getFileName());
        assertEquals(5, model.getTotalChunks());
        assertEquals(2, model.getChunkNumber());
        assertEquals("ZGF0YQ==", model.getBase64EncodedData());
    }

    @Test
    void noArgsConstructorAndSetters() {
        TransferModel model = new TransferModel();
        assertNull(model.getFileId());

        model.setFileId("id-2");
        model.setFileName("other.txt");
        model.setTotalChunks(3);
        model.setChunkNumber(1);
        model.setBase64EncodedData("YWJj");

        assertEquals("id-2", model.getFileId());
        assertEquals("other.txt", model.getFileName());
        assertEquals(3, model.getTotalChunks());
        assertEquals(1, model.getChunkNumber());
        assertEquals("YWJj", model.getBase64EncodedData());
    }
}
