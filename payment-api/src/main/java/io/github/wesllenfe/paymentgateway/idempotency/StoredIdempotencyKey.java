package io.github.wesllenfe.paymentgateway.idempotency;

import java.util.UUID;

public record StoredIdempotencyKey(byte[] requestHash, UUID paymentId, Integer responseStatus, String responseBody) {

    public boolean hasResponse() {
        return responseStatus != null && responseBody != null;
    }
}
