package com.darshit.kafka.producer.file;

import com.darshit.kafka.model.EncryptedChunk;
import com.darshit.kafka.service.EncryptionClient;
import com.darshit.kafka.configuration.Base64;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.darshit.kafka.logger.LoggableLogger;
import com.darshit.kafka.model.TransferModel;
import com.darshit.kafka.producer.MessageProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static com.darshit.kafka.Constants.*;

@Service
public class FileTransferService extends LoggableLogger {

    @Value("${application.kafka.max.chunk.size:512}")
    private Integer chunkSize;

    @Autowired
    private Base64 base64Service;

    @Autowired
    private MessageProducer producer;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private EncryptionClient encClient;

    @Value("${application.kafka.file.source.dir}")
    private String fileSourceDir;

    public boolean transfer(MultipartFile file) throws IOException {
        String fileId = UUID.randomUUID().toString();
        String fileName = file.getOriginalFilename();
        byte[] totalFileBytes = file.getBytes();
        int totalChunks = (int) Math.ceil((double) totalFileBytes.length / chunkSize);
        log.info("FileName={}  divided into {} chunks for transfer", fileName, totalChunks);
        List<CompletableFuture<Void>> futures = new ArrayList<>();
        for (int i = 0; i < totalChunks; i++) {
            int start = i * chunkSize;
            int end = Math.min(start + chunkSize, totalFileBytes.length);
            byte[] chunk = Arrays.copyOfRange(totalFileBytes, start, end);
            // ── Encrypt chunk before sending ──────────

            String finalI = "" + i;
            CompletableFuture<Void> future = encClient
                    .encryptAsync(chunk, fileId)
                    .thenAccept(encrypted -> {
                        ProducerRecord<String, String> record = new ProducerRecord<>("darshit-file-transfer", fileId, encrypted.getEncryptedChunk());
                        // set meta data in record header
                        record.headers().add(FILE_ID, fileId.getBytes(StandardCharsets.UTF_8));
                        record.headers().add(CHUNK_INDEX, finalI.getBytes(StandardCharsets.UTF_8));
                        record.headers().add(TOTAL_CHUNK, (totalChunks + "").getBytes(StandardCharsets.UTF_8));
                        record.headers().add(FILE_NAME, fileName.getBytes(StandardCharsets.UTF_8));
                        record.headers().add(ENCODE_AES_KEY, encrypted.getEncryptedAesKey().getBytes(StandardCharsets.UTF_8));
                        record.headers().add(ENCODED_IV_KEY, encrypted.getIv().getBytes(StandardCharsets.UTF_8));
                        producer.sendMessage(record);
                        log.info("Encrypted Chunk Sent, fileId={},  chunkIndex={},  totalchuns={}", fileId, finalI, totalChunks);
                    })
                    .exceptionally(ex -> {
                        log.error("failed to send enc chunk, fileId={}, chunkundex={}, error={}", fileId, finalI, ex.getMessage());
                        return null;
                    });
            futures.add(future);
        }
        CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .join();
        log.info("All chunks sent for file id: "+fileId);
        return true;
    }
}

