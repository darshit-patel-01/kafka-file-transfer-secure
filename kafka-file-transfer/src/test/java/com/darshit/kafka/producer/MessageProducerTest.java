package com.darshit.kafka.producer;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

@ExtendWith(MockitoExtension.class)
class MessageProducerTest {

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @InjectMocks
    private MessageProducer messageProducer;

    @Test
    void sendMessage_withKey_usesKeyedSend() {
        messageProducer.sendMessage("topic", "key-1", "payload");

        verify(kafkaTemplate).send("topic", "key-1", "payload");
        verifyNoMoreInteractions(kafkaTemplate);
    }

    @Test
    void sendMessage_withNullKey_usesKeylessSend() {
        messageProducer.sendMessage("topic", null, "payload");

        verify(kafkaTemplate).send("topic", "payload");
        verifyNoMoreInteractions(kafkaTemplate);
    }

    @Test
    void sendMessage_withBlankKey_usesKeylessSend() {
        messageProducer.sendMessage("topic", "   ", "payload");

        verify(kafkaTemplate).send("topic", "payload");
        verifyNoMoreInteractions(kafkaTemplate);
    }

    @Test
    void sendMessage_withProducerRecord_sendsRecord() {
        ProducerRecord<String, String> record =
                new ProducerRecord<>("topic", "key-1", "payload");

        messageProducer.sendMessage(record);

        verify(kafkaTemplate).send(record);
        verifyNoMoreInteractions(kafkaTemplate);
    }
}
