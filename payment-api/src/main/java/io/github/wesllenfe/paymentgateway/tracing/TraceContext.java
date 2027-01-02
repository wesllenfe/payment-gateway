package io.github.wesllenfe.paymentgateway.tracing;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;

import org.springframework.stereotype.Component;

@Component
public class TraceContext {

    private static final String TRACE_PARENT = "traceparent";

    private final Tracer tracer;
    private final Propagator propagator;

    public TraceContext(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    public String currentTraceParent() {
        Span span = tracer.currentSpan();
        if (span == null) {
            return null;
        }
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(span.context(), carrier, Map::put);
        return carrier.get(TRACE_PARENT);
    }

    public <T> T inChildSpan(String traceParent, String name, Supplier<T> work) {
        return inChildSpan(traceParent, name, null, work);
    }

    public <T> T inChildSpan(String traceParent, String name, Span.Kind kind, Supplier<T> work) {
        if (traceParent == null) {
            return work.get();
        }
        Span.Builder builder = propagator.extract(Map.of(TRACE_PARENT, traceParent), Map::get).name(name);
        Span span = (kind == null ? builder : builder.kind(kind)).start();
        try (Tracer.SpanInScope scope = tracer.withSpan(span)) {
            return work.get();
        } catch (RuntimeException e) {
            span.error(e);
            throw e;
        } finally {
            span.end();
        }
    }
}
