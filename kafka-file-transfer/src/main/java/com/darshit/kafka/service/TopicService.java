package com.darshit.kafka.service;

import com.darshit.kafka.logger.LoggableLogger;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.stereotype.Service;

import java.util.Collections;

@Service
@RequiredArgsConstructor
public class TopicService extends LoggableLogger {

    private final AdminClient adminClient;

    public String createTopic(String topicName, int partitions, short replicationFactor) {
        NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);

        try {
            adminClient.createTopics(Collections.singleton(newTopic)).all().get();
            return "Topic created: " + topicName;
        } catch (Exception e) {
            return "Failed to create topic: " + e.getMessage();
        }
    }
}
