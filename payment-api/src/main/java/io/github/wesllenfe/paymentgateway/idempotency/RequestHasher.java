package io.github.wesllenfe.paymentgateway.idempotency;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

@Component
public class RequestHasher {

    private final JsonMapper jsonMapper;

    public RequestHasher(JsonMapper jsonMapper) {
        this.jsonMapper = jsonMapper;
    }

    public byte[] hash(Record request) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(jsonMapper.writeValueAsBytes(request));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required by every Java platform", e);
        }
    }
}
