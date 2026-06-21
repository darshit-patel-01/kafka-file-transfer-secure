package com.darshit.kafka.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class EncryptedChunk {

    private String encryptedChunk;      // base64 encoded
    private int chunkIndex;
    private String encryptedAesKey;     // base64 encoded
    private String iv;                  // base64 encoded
    private String chunkKey;            // chunk key

}
