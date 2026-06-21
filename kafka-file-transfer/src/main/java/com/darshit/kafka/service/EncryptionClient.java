package com.darshit.kafka.service;

import com.darshit.kafka.model.EncryptedChunk;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
public class EncryptionClient {

    private final RestTemplate restTemplate;

    @Value("${encryption.service.url:http://localhost:5000}")
    private String encryptionServiceUrl;

    public EncryptionClient(RestTemplate restTemplate) {
        this.restTemplate = restTemplate;
    }

    // ── Non-blocking Encrypt ───────────────────────
    @Async
    public CompletableFuture<EncryptedChunk> encryptAsync(byte[] chunkBytes, String fileId) {
        return CompletableFuture.supplyAsync(() -> {
            String base64Chunk = Base64.getEncoder().encodeToString(chunkBytes);

            Map<String, String> request = new HashMap<>();
            request.put("chunk", base64Chunk);
            request.put("fileId", fileId);

            Map response = restTemplate.postForObject(
                    encryptionServiceUrl + "/encrypt",
                    request,
                    Map.class
            );

            return new EncryptedChunk(
                    (String) response.get("encrypted_chunk"),
                    0,
                    (String) response.get("encrypted_aes_key"),
                    (String) response.get("iv"),
                    ""
            );
        });
    }

    // ── Non-blocking Decrypt ───────────────────────
    @Async
    public CompletableFuture<byte[]> decryptAsync(EncryptedChunk encryptedChunk) {
        return CompletableFuture.supplyAsync(() -> {
            Map<String, String> request = new HashMap<>();
            request.put("encrypted_chunk",   encryptedChunk.getEncryptedChunk());
            request.put("encrypted_aes_key", encryptedChunk.getEncryptedAesKey());
            request.put("iv",                encryptedChunk.getIv());
            request.put("fileId",            encryptedChunk.getChunkKey());

            Map response = restTemplate.postForObject(
                    encryptionServiceUrl + "/decrypt",
                    request,
                    Map.class
            );

            String base64Decrypted = (String) response.get("decrypted_chunk");
            log.info("Decrypted Successfully. key={},  chunk={}", encryptedChunk.getChunkKey(), encryptedChunk.getChunkIndex());
            return Base64.getDecoder().decode(base64Decrypted);
        });
    }
}