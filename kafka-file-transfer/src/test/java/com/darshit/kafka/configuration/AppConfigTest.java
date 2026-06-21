package com.darshit.kafka.configuration;

import org.junit.jupiter.api.Test;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.web.client.RestTemplate;

import java.util.concurrent.Executor;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class AppConfigTest {

    private final AppConfig appConfig = new AppConfig();

    @Test
    void restTemplate_isCreated() {
        RestTemplate restTemplate = appConfig.restTemplate();

        assertNotNull(restTemplate);
    }

    @Test
    void encryptionTaskExecutor_isConfiguredWithExpectedSettings() {
        Executor executor = appConfig.encryptionTaskExecutor();

        assertNotNull(executor);
        ThreadPoolTaskExecutor poolExecutor = assertInstanceOf(ThreadPoolTaskExecutor.class, executor);
        assertEquals(20, poolExecutor.getCorePoolSize());
        assertEquals(100, poolExecutor.getMaxPoolSize());
        assertEquals("encryption-", poolExecutor.getThreadNamePrefix());
    }
}
