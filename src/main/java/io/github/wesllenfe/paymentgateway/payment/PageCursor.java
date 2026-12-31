package io.github.wesllenfe.paymentgateway.payment;

import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.util.Base64;
import java.util.UUID;

public record PageCursor(Instant createdAt, UUID id) {

    private static final String SEPARATOR = "|";

    public static PageCursor after(Payment payment) {
        return new PageCursor(payment.createdAt(), payment.id());
    }

    public String encode() {
        String raw = createdAt + SEPARATOR + id;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }

    public static PageCursor decode(String encoded) {
        try {
            String raw = new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
            int separator = raw.indexOf(SEPARATOR);
            if (separator < 0) {
                throw new InvalidCursorException();
            }
            return new PageCursor(Instant.parse(raw.substring(0, separator)),
                UUID.fromString(raw.substring(separator + 1)));
        } catch (IllegalArgumentException | DateTimeException e) {
            throw new InvalidCursorException();
        }
    }
}
