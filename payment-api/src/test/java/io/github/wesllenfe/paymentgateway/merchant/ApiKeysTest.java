package io.github.wesllenfe.paymentgateway.merchant;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HexFormat;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.Test;

class ApiKeysTest {

    @Test
    void generatesLongUrlSafeKeys() {
        String key = ApiKeys.generate();

        assertThat(key).startsWith("sk_").hasSize(3 + 43).matches("sk_[A-Za-z0-9_-]+");
    }

    @Test
    void generatesDistinctKeys() {
        Set<String> keys = IntStream.range(0, 1_000).mapToObj(i -> ApiKeys.generate()).collect(Collectors.toSet());

        assertThat(keys).hasSize(1_000);
    }

    @Test
    void hashesWithSha256() {
        assertThat(HexFormat.of().formatHex(ApiKeys.sha256("abc")))
            .isEqualTo("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    }

    @Test
    void localSampleKeyMatchesSeededHash() {
        assertThat(HexFormat.of().formatHex(ApiKeys.sha256("sk_local_merchantA_7Xq2mV9pL4rT8sW1nB6cZ3dF5gH0jK")))
            .isEqualTo("fd7f1b2f33389762f59bb752160ce08ba91053a8e835bf0a636c7f7b94106dbf");
    }
}
