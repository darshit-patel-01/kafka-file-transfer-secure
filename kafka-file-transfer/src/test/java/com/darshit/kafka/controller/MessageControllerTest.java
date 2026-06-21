package com.darshit.kafka.controller;

import com.darshit.kafka.producer.MessageProducer;
import com.darshit.kafka.producer.file.FileTransferService;
import com.darshit.kafka.service.TopicService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.util.ReflectionTestUtils;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class MessageControllerTest {

    @Mock
    private MessageProducer producer;
    @Mock
    private TopicService topicService;
    @Mock
    private FileTransferService fileTransferService;

    private MessageController controller;

    @BeforeEach
    void setUp() {
        controller = new MessageController(producer, topicService);
        ReflectionTestUtils.setField(controller, "fileTransferService", fileTransferService);
    }

    @Test
    void createTopic_delegatesToTopicService() {
        when(topicService.createTopic("t1", 3, (short) 2)).thenReturn("Topic created: t1");

        String result = controller.createTopic("t1", 3, (short) 2);

        assertEquals("Topic created: t1", result);
        verify(topicService).createTopic("t1", 3, (short) 2);
    }

    @Test
    void sendMessage_sendsWithEmptyKeyAndReturnsConfirmation() {
        String result = controller.sendMessage("hello", "my-topic");

        assertEquals("Message sent: helloto topic:my-topic", result);
        verify(producer).sendMessage("my-topic", "", "hello");
    }

    @Test
    void transferFile_successPath() throws IOException {
        MockMultipartFile file = new MockMultipartFile(
                "file", "sample.pdf", "application/pdf", "hello".getBytes());
        when(fileTransferService.transfer(file)).thenReturn(true);

        ResponseEntity<String> response = controller.transferFile(file);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertEquals("File successfully sent to consumer", response.getBody());
        verify(fileTransferService).transfer(file);
    }

    @Test
    void transferFile_failurePath() throws IOException {
        MockMultipartFile file = new MockMultipartFile(
                "file", "sample.pdf", "application/pdf", "hello".getBytes());
        when(fileTransferService.transfer(file)).thenReturn(false);

        ResponseEntity<String> response = controller.transferFile(file);

        assertEquals(HttpStatus.INTERNAL_SERVER_ERROR, response.getStatusCode());
        assertEquals("Error while sending file to Kafka", response.getBody());
        verify(fileTransferService).transfer(file);
    }

    @Test
    void transferFile_rejectsEmptyFile() throws IOException {
        MockMultipartFile file = new MockMultipartFile(
                "file", "empty.pdf", "application/pdf", new byte[0]);

        ResponseEntity<String> response = controller.transferFile(file);

        assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
        assertEquals("No file selected", response.getBody());
        verifyNoInteractions(fileTransferService);
    }
}
