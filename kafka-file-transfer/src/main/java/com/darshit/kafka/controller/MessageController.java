package com.darshit.kafka.controller;

import com.darshit.kafka.logger.LoggableLogger;
import com.darshit.kafka.producer.MessageProducer;
import com.darshit.kafka.producer.file.FileTransferService;
import com.darshit.kafka.service.TopicService;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;

@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
public class MessageController extends LoggableLogger  {

    private final MessageProducer producer;

    private final TopicService topicService;

    @Autowired
    private FileTransferService fileTransferService;

    @PostMapping("/create")
    public String createTopic(
            @RequestParam String name,
            @RequestParam(defaultValue = "1") int partitions,
            @RequestParam(defaultValue = "1") short replicationFactor
    ) {
        return topicService.createTopic(name, partitions, replicationFactor);
    }

    @PostMapping("/send")
    public String sendMessage(@RequestParam String message, @RequestParam String topicName) {
        producer.sendMessage(topicName, "", message);
        return "Message sent: " + message + "to topic:"+topicName;
    }

    @PostMapping(path = "/transfer", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<String> transferFile(@RequestPart("file") MultipartFile file) throws IOException {
        if (file.isEmpty()) {
            return ResponseEntity.badRequest().body("No file selected");
        }
        if (fileTransferService.transfer(file)) {
            log.info("File successfully sent to consumer, filename={}, size={}",
                    file.getOriginalFilename(), file.getSize());
            return ResponseEntity.ok("File successfully sent to consumer");
        } else {
            log.info("Error while sending file to Kafka, filename={}", file.getOriginalFilename());
            return ResponseEntity.internalServerError().body("Error while sending file to Kafka");
        }
    }

}
