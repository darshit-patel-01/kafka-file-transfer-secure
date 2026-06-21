package com.darshit.kafka.service;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TopicServiceTest {

    @Mock
    private AdminClient adminClient;
    @Mock
    private CreateTopicsResult createTopicsResult;
    @Mock
    private KafkaFuture<Void> kafkaFuture;

    @InjectMocks
    private TopicService topicService;

    @SuppressWarnings("unchecked")
    private void stubChain() {
        when(adminClient.createTopics(anyCollection())).thenReturn(createTopicsResult);
        when(createTopicsResult.all()).thenReturn(kafkaFuture);
    }

    @Test
    void createTopic_returnsSuccessMessage() throws Exception {
        stubChain();
        when(kafkaFuture.get()).thenReturn(null);

        String result = topicService.createTopic("orders", 3, (short) 1);

        assertEquals("Topic created: orders", result);
    }

    @Test
    void createTopic_returnsFailureMessageOnException() throws Exception {
        stubChain();
        when(kafkaFuture.get())
                .thenThrow(new ExecutionException("boom", new RuntimeException("boom")));

        String result = topicService.createTopic("orders", 3, (short) 1);

        assertTrue(result.startsWith("Failed to create topic:"));
    }
}
