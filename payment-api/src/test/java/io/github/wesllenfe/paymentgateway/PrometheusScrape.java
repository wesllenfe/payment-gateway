package io.github.wesllenfe.paymentgateway;

import java.util.Arrays;
import java.util.Map;
import java.util.OptionalDouble;

public record PrometheusScrape(String body) {

    public OptionalDouble value(String name, Map<String, String> labels) {
        return Arrays.stream(body.split("\n"))
            .filter(line -> !line.startsWith("#"))
            .filter(line -> line.startsWith(name + "{") || line.startsWith(name + " "))
            .filter(line -> labels.entrySet().stream()
                .allMatch(label -> line.contains(label.getKey() + "=\"" + label.getValue() + "\"")))
            .mapToDouble(line -> Double.parseDouble(line.substring(line.lastIndexOf(' ') + 1)))
            .reduce(Double::sum);
    }

    public double valueOrZero(String name, Map<String, String> labels) {
        return value(name, labels).orElse(0);
    }

    public boolean has(String name) {
        return value(name, Map.of()).isPresent();
    }
}
