package com.darshit.kafka.consumer;

import com.darshit.kafka.consumer.file.FileAggregatorService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class MessageConsumerTest {

    @Mock
    private FileAggregatorService aggregatorService;

    @InjectMocks
    private MessageConsumer messageConsumer;

    @Test
    void listen_doesNotTouchAggregator() {
        messageConsumer.listen("just a log message");

        verifyNoInteractions(aggregatorService);
    }

    @Test
    void readFile_delegatesToAggregator() throws IOException {
        ConsumerRecord<String, String> record =
                new ConsumerRecord<>("darshit-file-transfer", 0, 0L, "x", "payload");

        messageConsumer.readFile(record);

        verify(aggregatorService).loadData(record);
    }
}
