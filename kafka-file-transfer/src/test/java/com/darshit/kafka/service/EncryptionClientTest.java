package com.darshit.kafka.service;

import com.darshit.kafka.model.EncryptedChunk;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.web.client.RestTemplate;

import java.util.Base64;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EncryptionClientTest {

    private static final String BASE_URL = "http://enc-service:5000";

    @Mock
    private RestTemplate restTemplate;

    private EncryptionClient client;

    @BeforeEach
    void setUp() {
        client = new EncryptionClient(restTemplate);
        ReflectionTestUtils.setField(client, "encryptionServiceUrl", BASE_URL);
    }

    @Test
    @SuppressWarnings("unchecked")
    void encryptAsync_postsBase64ChunkAndMapsResponse() {
        byte[] chunk = "hello".getBytes();
        Map<String, String> response = new HashMap<>();
        response.put("encrypted_chunk", "enc-chunk");
        response.put("encrypted_aes_key", "enc-aes");
        response.put("iv", "iv-value");

        when(restTemplate.postForObject(eq(BASE_URL + "/encrypt"), any(), eq(Map.class)))
                .thenReturn(response);

        EncryptedChunk result = client.encryptAsync(chunk, "1234").join();

        assertEquals("enc-chunk", result.getEncryptedChunk());
        assertEquals("enc-aes", result.getEncryptedAesKey());
        assertEquals("iv-value", result.getIv());

        ArgumentCaptor<Map> bodyCaptor = ArgumentCaptor.forClass(Map.class);
        verify(restTemplate).postForObject(eq(BASE_URL + "/encrypt"), bodyCaptor.capture(), eq(Map.class));
        assertEquals(Base64.getEncoder().encodeToString(chunk), bodyCaptor.getValue().get("chunk"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void decryptAsync_postsEncryptedFieldsAndDecodesResponse() {
        byte[] plain = "plain-data".getBytes();
        String base64Plain = Base64.getEncoder().encodeToString(plain);
        Map<String, String> response = new HashMap<>();
        response.put("decrypted_chunk", base64Plain);

        when(restTemplate.postForObject(eq(BASE_URL + "/decrypt"), any(), eq(Map.class)))
                .thenReturn(response);

        EncryptedChunk encryptedChunk = new EncryptedChunk("enc-chunk", 0, "enc-aes", "iv-value", "");
        byte[] result = client.decryptAsync(encryptedChunk).join();

        assertArrayEquals(plain, result);

        ArgumentCaptor<Map> bodyCaptor = ArgumentCaptor.forClass(Map.class);
        verify(restTemplate).postForObject(eq(BASE_URL + "/decrypt"), bodyCaptor.capture(), eq(Map.class));
        Map<String, String> body = bodyCaptor.getValue();
        assertEquals("enc-chunk", body.get("encrypted_chunk"));
        assertEquals("enc-aes", body.get("encrypted_aes_key"));
        assertEquals("iv-value", body.get("iv"));
    }
}
