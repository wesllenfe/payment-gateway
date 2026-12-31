package io.github.wesllenfe.paymentgateway.payment;

public class InvalidCursorException extends RuntimeException {

    public InvalidCursorException() {
        super("Invalid pagination cursor");
    }
}
