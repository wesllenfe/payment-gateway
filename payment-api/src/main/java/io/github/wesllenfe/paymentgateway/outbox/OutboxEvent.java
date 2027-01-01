package io.github.wesllenfe.paymentgateway.outbox;

import java.util.UUID;

public record OutboxEvent(long position, UUID eventId, UUID aggregateId, String topic, String payload,
                          String traceParent) {
}
