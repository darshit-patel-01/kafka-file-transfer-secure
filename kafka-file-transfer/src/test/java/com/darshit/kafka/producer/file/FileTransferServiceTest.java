package com.darshit.kafka.producer.file;

import com.darshit.kafka.configuration.Base64;
import com.darshit.kafka.model.EncryptedChunk;
import com.darshit.kafka.producer.MessageProducer;
import com.darshit.kafka.service.EncryptionClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static com.darshit.kafka.Constants.CHUNK_INDEX;
import static com.darshit.kafka.Constants.FILE_ID;
import static com.darshit.kafka.Constants.FILE_NAME;
import static com.darshit.kafka.Constants.TOTAL_CHUNK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileTransferServiceTest {

    private static final String FILE_NAME_VALUE = "sample-50-MB-pdf-file.pdf";

    @Mock
    private MessageProducer producer;

    @Mock
    private EncryptionClient encClient;

    private final Base64 base64 = new Base64();
    private final ObjectMapper objectMapper = new ObjectMapper();

    private FileTransferService newService(String sourceDir, int chunkSize) {
        FileTransferService service = new FileTransferService();
        ReflectionTestUtils.setField(service, "base64Service", base64);
        ReflectionTestUtils.setField(service, "producer", producer);
        ReflectionTestUtils.setField(service, "objectMapper", objectMapper);
        ReflectionTestUtils.setField(service, "encClient", encClient);
        ReflectionTestUtils.setField(service, "fileSourceDir", sourceDir);
        ReflectionTestUtils.setField(service, "chunkSize", chunkSize);
        return service;
    }

    @Test
    void transfer_splitsFileIntoChunksEncryptsAndSendsEach(@TempDir java.io.File tempDir) throws IOException {
        String sourceDir = tempDir.getAbsolutePath() + java.io.File.separator;
        byte[] content = new byte[10];
        for (int i = 0; i < content.length; i++) {
            content[i] = (byte) i;
        }
        MockMultipartFile file = new MockMultipartFile(
                "file", FILE_NAME_VALUE, "application/pdf", content);

        when(encClient.encryptAsync(any(byte[].class), any(String.class)))
                .thenReturn(CompletableFuture.completedFuture(
                        new EncryptedChunk("enc-chunk", 0, "enc-aes-key", "iv", "")));

        FileTransferService service = newService(sourceDir, 4);

        boolean result = service.transfer(file);

        assertTrue(result);
        // 10 bytes / 4 = 3 chunks (4, 4, 2)
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(producer, times(3)).sendMessage(captor.capture());

        List<ProducerRecord<String, String>> sent = captor.getAllValues();
        for (ProducerRecord<String, String> record : sent) {
            assertEquals("darshit-file-transfer", record.topic());
            assertEquals("enc-chunk", record.value());
            assertEquals(FILE_NAME_VALUE,
                    new String(record.headers().lastHeader(FILE_NAME).value(), StandardCharsets.UTF_8));
            assertEquals("3",
                    new String(record.headers().lastHeader(TOTAL_CHUNK).value(), StandardCharsets.UTF_8));
            // every record carries the same file id and chunk-index header
            assertTrue(record.headers().lastHeader(FILE_ID) != null);
            assertTrue(record.headers().lastHeader(CHUNK_INDEX) != null);
        }
    }

    @Test
    void transfer_handlesEncryptionFailureWithoutSending(@TempDir java.io.File tempDir) throws IOException {
        String sourceDir = tempDir.getAbsolutePath() + java.io.File.separator;
        MockMultipartFile file = new MockMultipartFile(
                "file", FILE_NAME_VALUE, "application/pdf", new byte[]{1, 2, 3, 4});

        CompletableFuture<EncryptedChunk> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("encryption boom"));
        when(encClient.encryptAsync(any(byte[].class), any(String.class))).thenReturn(failed);

        FileTransferService service = newService(sourceDir, 4);

        // Per-chunk failures are swallowed by .exceptionally(...), so transfer still completes
        boolean result = service.transfer(file);

        assertTrue(result);
        verify(producer, never()).sendMessage(any(ProducerRecord.class));
    }

    @Test
    void transfer_throwsWhenFileReadFails(@TempDir java.io.File tempDir) throws IOException {
        String sourceDir = tempDir.getAbsolutePath() + java.io.File.separator;

        MultipartFile file = mock(MultipartFile.class);
        when(file.getOriginalFilename()).thenReturn(FILE_NAME_VALUE);
        when(file.getBytes()).thenThrow(new IOException("read boom"));

        FileTransferService service = newService(sourceDir, 512);

        assertThrows(IOException.class, () -> service.transfer(file));
    }
}
