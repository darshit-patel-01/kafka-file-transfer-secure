package com.darshit.kafka.consumer.file;

import com.darshit.kafka.configuration.Base64;
import com.darshit.kafka.model.EncryptedChunk;
import com.darshit.kafka.service.EncryptionClient;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static com.darshit.kafka.Constants.CHUNK_INDEX;
import static com.darshit.kafka.Constants.ENCODED_IV_KEY;
import static com.darshit.kafka.Constants.ENCODE_AES_KEY;
import static com.darshit.kafka.Constants.FILE_ID;
import static com.darshit.kafka.Constants.FILE_NAME;
import static com.darshit.kafka.Constants.TOTAL_CHUNK;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class FileAggregatorServiceTest {

    @Mock
    private RedisTemplate<String, byte[]> redisTemplate;

    @Mock
    @SuppressWarnings("rawtypes")
    private HashOperations hashOperations;

    @Mock
    private EncryptionClient decryptionClient;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Base64 base64 = new Base64();

    private FileAggregatorService service;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp(@TempDir Path tempDir) {
        service = new FileAggregatorService();
        ReflectionTestUtils.setField(service, "objectMapper", objectMapper);
        ReflectionTestUtils.setField(service, "redisTemplate", redisTemplate);
        ReflectionTestUtils.setField(service, "base64", base64);
        ReflectionTestUtils.setField(service, "decryptionClient", decryptionClient);
        ReflectionTestUtils.setField(service, "outputDir", tempDir.toString() + java.io.File.separator);
        ReflectionTestUtils.setField(service, "ttl", Duration.ofHours(1));

        lenient().when(redisTemplate.opsForHash()).thenReturn(hashOperations);
    }

    private ConsumerRecord<String, String> recordFor(String fileId, int chunkIndex, int totalChunks) {
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>("darshit-file-transfer", 0, chunkIndex, fileId, "encrypted-payload");
        record.headers().add(FILE_ID, fileId.getBytes(StandardCharsets.UTF_8));
        record.headers().add(CHUNK_INDEX, String.valueOf(chunkIndex).getBytes(StandardCharsets.UTF_8));
        record.headers().add(TOTAL_CHUNK, String.valueOf(totalChunks).getBytes(StandardCharsets.UTF_8));
        record.headers().add(FILE_NAME, "out.bin".getBytes(StandardCharsets.UTF_8));
        record.headers().add(ENCODE_AES_KEY, "aes-key".getBytes(StandardCharsets.UTF_8));
        record.headers().add(ENCODED_IV_KEY, "iv-key".getBytes(StandardCharsets.UTF_8));
        return record;
    }

    @Test
    @SuppressWarnings("unchecked")
    void loadData_storesChunkButDoesNotAssembleWhenIncomplete() {
        ConsumerRecord<String, String> record = recordFor("file-1", 0, 3);
        String chunkKey = "file:file-1:chunks";
        byte[] decrypted = "abc".getBytes();

        when(decryptionClient.decryptAsync(any(EncryptedChunk.class)))
                .thenReturn(CompletableFuture.completedFuture(decrypted));
        when(hashOperations.size(chunkKey)).thenReturn(1L);

        service.loadData(record);

        verify(hashOperations).put(eq(chunkKey), eq("0"), eq(decrypted));
        verify(redisTemplate).expire(eq(chunkKey), eq(Duration.ofHours(1)));
        // Not all chunks present -> nothing deleted, no assembly
        verify(redisTemplate, never()).delete(chunkKey);
    }

    @Test
    @SuppressWarnings("unchecked")
    void loadData_assemblesFileWhenAllChunksReceived(@TempDir Path tempDir) throws IOException {
        ReflectionTestUtils.setField(service, "outputDir", tempDir.toString() + java.io.File.separator);

        byte[] chunk0 = "Hello, ".getBytes();
        byte[] chunk1 = "World!".getBytes();
        ConsumerRecord<String, String> record = recordFor("file-2", 1, 2);
        String chunkKey = "file:file-2:chunks";

        when(decryptionClient.decryptAsync(any(EncryptedChunk.class)))
                .thenReturn(CompletableFuture.completedFuture(chunk1));
        when(hashOperations.size(chunkKey)).thenReturn(2L);
        when(hashOperations.get(chunkKey, "0")).thenReturn(chunk0);
        when(hashOperations.get(chunkKey, "1")).thenReturn(chunk1);

        service.loadData(record);

        Path expected = tempDir.resolve("file-2").resolve("out.bin");
        assertTrue(Files.exists(expected));
        byte[] written = Files.readAllBytes(expected);
        byte[] full = new byte[chunk0.length + chunk1.length];
        System.arraycopy(chunk0, 0, full, 0, chunk0.length);
        System.arraycopy(chunk1, 0, full, chunk0.length, chunk1.length);
        assertArrayEquals(full, written);

        verify(redisTemplate).delete(chunkKey);
    }

    @Test
    @SuppressWarnings("unchecked")
    void loadData_handlesAssemblyIOExceptionGracefully(@TempDir Path tempDir) throws IOException {
        // Point outputDir at a regular file so assembleFile's createDirectories fails with an IOException
        Path notADir = Files.createFile(tempDir.resolve("not-a-dir"));
        ReflectionTestUtils.setField(service, "outputDir", notADir.toString() + java.io.File.separator);

        ConsumerRecord<String, String> record = recordFor("file-4", 0, 1);
        String chunkKey = "file:file-4:chunks";

        when(decryptionClient.decryptAsync(any(EncryptedChunk.class)))
                .thenReturn(CompletableFuture.completedFuture("x".getBytes()));
        when(hashOperations.size(chunkKey)).thenReturn(1L);

        // The IOException is wrapped and routed through .exceptionally(...), so loadData must not throw
        service.loadData(record);

        verify(redisTemplate, never()).delete(chunkKey);
    }

    @Test
    @SuppressWarnings("unchecked")
    void loadData_doesNotStoreWhenDecryptionFails() {
        ConsumerRecord<String, String> record = recordFor("file-3", 0, 2);

        CompletableFuture<byte[]> failed = new CompletableFuture<>();
        failed.completeExceptionally(new RuntimeException("boom"));
        when(decryptionClient.decryptAsync(any(EncryptedChunk.class))).thenReturn(failed);

        service.loadData(record);

        verify(hashOperations, never()).put(any(), any(), any());
        verify(redisTemplate, never()).delete(any(String.class));
    }
}
