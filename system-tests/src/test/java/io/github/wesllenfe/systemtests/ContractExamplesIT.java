package io.github.wesllenfe.systemtests;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ContractExamplesIT {

    private static final Path ROOT = Path.of(System.getProperty("repositoryRoot", ".."));

    @ParameterizedTest
    @ValueSource(strings = {"payments.created.v1.json", "risk.decisions.v1.json"})
    void bothModulesTestAgainstTheSameEventExample(String example) throws IOException {
        String inPaymentApi = read(ROOT.resolve("payment-api/src/test/resources/contracts").resolve(example));
        String inRiskService = read(ROOT.resolve("risk-service/src/test/resources/contracts").resolve(example));

        assertThat(inRiskService).isEqualTo(inPaymentApi);
    }

    private static String read(Path path) throws IOException {
        return Files.readString(path).replace("\r\n", "\n");
    }
}
