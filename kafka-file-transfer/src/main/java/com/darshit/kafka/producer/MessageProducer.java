package com.darshit.kafka.producer;

import com.darshit.kafka.logger.LoggableLogger;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class MessageProducer extends LoggableLogger {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public void sendMessage(String topicName, String key, String message) {
        if (key == null || key.trim().isEmpty()) {
            kafkaTemplate.send(topicName, message);
        } else {
            kafkaTemplate.send(topicName, key, message);
        }

    }

    public void sendMessage(ProducerRecord record) {
        kafkaTemplate.send(record);
    }

}
