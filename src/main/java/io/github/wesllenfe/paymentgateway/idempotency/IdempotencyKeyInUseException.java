package io.github.wesllenfe.paymentgateway.idempotency;

public class IdempotencyKeyInUseException extends RuntimeException {

    public IdempotencyKeyInUseException(String key, Throwable cause) {
        super("Another request with idempotency key '" + key + "' is still in progress", cause);
    }
}
