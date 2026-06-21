package com.darshit.kafka.consumer.file;

import com.darshit.kafka.configuration.Base64;
import com.darshit.kafka.model.EncryptedChunk;
import com.darshit.kafka.model.TransferModel;
import com.darshit.kafka.service.EncryptionClient;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

import static com.darshit.kafka.Constants.*;

@Slf4j
@Service
public class FileAggregatorService {

    @Autowired
    private ObjectMapper objectMapper;
    @Autowired private RedisTemplate<String, byte[]> redisTemplate;
    @Autowired
    private Base64 base64;

    @Value("${application.kafka.file.output.dir}")
    String outputDir;

    @Autowired
    private EncryptionClient decryptionClient;

    @Value("${application.kafka.file.chunk-ttl}")
    private Duration ttl;

    public void loadData(ConsumerRecord<String, String> record) {
        Headers headers     = record.headers();
        String fileId       = new String(headers.lastHeader(FILE_ID).value());
        int chunkIndex      = Integer.parseInt(new String(headers.lastHeader(CHUNK_INDEX).value()));
        int totalChunks     = Integer.parseInt(new String(headers.lastHeader(TOTAL_CHUNK).value()));
        String fileName     = new String(headers.lastHeader(FILE_NAME).value());
        String encodeAESKey = new String(headers.lastHeader(ENCODE_AES_KEY).value());
        String encodedIVKey = new String(headers.lastHeader(ENCODED_IV_KEY).value());

        HashOperations<String, String, byte[]> hash = redisTemplate.opsForHash();
        String chunkKey = "file:"+fileId+":chunks";

        decryptionClient.decryptAsync(new EncryptedChunk(record.value(), chunkIndex, encodeAESKey, encodedIVKey, chunkKey))
                .thenAccept(dec -> {
                    hash.put(chunkKey, String.valueOf(chunkIndex), dec);
                    redisTemplate.expire(chunkKey, ttl);

                    Long totalReceivedCHunks = hash.size(chunkKey);

                    if (totalReceivedCHunks.intValue() == totalChunks) {
                        try {
                            assembleFile(new TransferModel(fileId, fileName, totalChunks, 0, ""));
                        } catch (IOException ioe) {
                            throw new RuntimeException(ioe);
                        }
                    }
                })
                .exceptionally(e -> {
                    log.error("Error while decrypting chunk, chunkindex={}, error={}", chunkIndex, e.getMessage());
                    return null;
                });

    }

    private void assembleFile(TransferModel model) throws IOException {
        String opDirWithFileId = outputDir + model.getFileId();
        Files.createDirectories(Path.of(opDirWithFileId));
        Path outputPath = Path.of(opDirWithFileId + File.separator +model.getFileName());

        HashOperations<String , String, byte[]> hash = redisTemplate.opsForHash();
        String chunkKey = "file:"+model.getFileId()+":chunks";

        try (OutputStream os = Files.newOutputStream(outputPath)) {
            for (int i=0; i< model.getTotalChunks() ;i++) {
                os.write(hash.get(chunkKey, "" + i));
            }
        }
        // once written, remove it from redis
        redisTemplate.delete(chunkKey);
        log.info("File successfully written at {} location", outputPath);
    }

}
