package com.darshit.kafka.model;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@AllArgsConstructor
@NoArgsConstructor
@Getter
@Setter
public class TransferModel {

    private String fileId;
    private String fileName;
    private Integer totalChunks;
    private Integer chunkNumber;
    private String base64EncodedData;

}
