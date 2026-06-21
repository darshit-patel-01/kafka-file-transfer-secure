package com.darshit.kafka.configuration;

import org.apache.kafka.clients.admin.AdminClient;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertNotNull;

class KafkaAdminConfigTest {

    @Test
    void adminClient_isCreatedFromBootstrapServers() {
        KafkaAdminConfig config = new KafkaAdminConfig("localhost:9092");

        try (AdminClient client = config.adminClient()) {
            assertNotNull(client);
        }
    }
}
