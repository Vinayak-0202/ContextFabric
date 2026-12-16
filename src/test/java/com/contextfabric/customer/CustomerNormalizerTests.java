package com.contextfabric.customer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CustomerNormalizerTests {

    private final JsonMapper json = JsonMapper.builder().build();
    private final CustomerNormalizer normalizer = new CustomerNormalizer();

    @Test
    void acceptsDatabaseCharacterLimitsAndMaximumLongVersion() {
        String id = "C".repeat(200);
        String name = "\uD83D\uDE00".repeat(200);
        String email = "a".repeat(308) + "@example.com";
        ObjectNode payload = json.createObjectNode()
                .put("customerId", id).put("name", name).put("email", email).put("sourceVersion", Long.MAX_VALUE);

        assertThat(normalizer.normalize(payload)).isEqualTo(new CustomerSnapshot(id, name, email, Long.MAX_VALUE));
    }

    @ParameterizedTest
    @ValueSource(strings = {"customerId", "name", "email", "sourceVersion"})
    void rejectsMissingRequiredFields(String field) {
        ObjectNode payload = validPayload();
        payload.remove(field);

        assertThatThrownBy(() -> normalizer.normalize(payload))
                .isInstanceOf(InvalidCustomerEventException.class).hasMessageContaining(field);
    }

    @ParameterizedTest
    @CsvSource({"customerId, 200", "name, 200", "email, 320"})
    void rejectsOversizeStrings(String field, int maxLength) {
        ObjectNode payload = validPayload().put(field, "a".repeat(maxLength + 1));

        assertThatThrownBy(() -> normalizer.normalize(payload))
                .isInstanceOf(InvalidCustomerEventException.class).hasMessageContaining(field);
    }

    @ParameterizedTest
    @ValueSource(strings = {"42", "true", "null", "[]", "{}", "\"\"", "\"  \""})
    void rejectsNonStringAndBlankFields(String value) {
        ObjectNode payload = validPayload();
        payload.set("name", json.readTree(value));

        assertThatThrownBy(() -> normalizer.normalize(payload))
                .isInstanceOf(InvalidCustomerEventException.class).hasMessageContaining("name");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "1.5", "1.0", "9223372036854775808", "\"1\"", "true", "null"})
    void rejectsNonIntegralNonPositiveOrOutOfRangeVersions(String value) {
        ObjectNode payload = validPayload();
        payload.set("sourceVersion", json.readTree(value));

        assertThatThrownBy(() -> normalizer.normalize(payload))
                .isInstanceOf(InvalidCustomerEventException.class).hasMessageContaining("sourceVersion");
    }

    private ObjectNode validPayload() {
        return json.createObjectNode().put("customerId", "CUS-101").put("name", "Alex")
                .put("email", "alex@example.com").put("sourceVersion", 1L);
    }
}
