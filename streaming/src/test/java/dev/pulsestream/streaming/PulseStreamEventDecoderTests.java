package dev.pulsestream.streaming;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PulseStreamEventDecoderTests {

	private static final Map<String, Object> VALID_FIELDS = Map.of(
			"eventId", "7acb8eaa-8649-4c8f-a0d7-6ac526320f95",
			"service", "payments-api",
			"occurredAt", "2026-01-01T12:00:15Z",
			"level", "ERROR");

	private final PulseStreamEventDecoder decoder = new PulseStreamEventDecoder();

	private final JsonMapper jsonMapper = JsonMapper.builder().build();

	@Test
	void decodesTypedEvent() {
		var expected = new PulseStreamEvent(
				UUID.fromString("7acb8eaa-8649-4c8f-a0d7-6ac526320f95"),
				"payments-api",
				Instant.parse("2026-01-01T12:00:15Z"),
				PulseStreamEvent.Level.ERROR);

		assertEquals(expected, decoder.decode(jsonMapper.writeValueAsString(VALID_FIELDS)));
	}

	@ParameterizedTest
	@ValueSource(strings = {"{", "{} {}", "[]", "null"})
	void rejectsMalformedOrNonObjectJson(String payload) {
		assertThrows(IllegalArgumentException.class, () -> decoder.decode(payload));
	}

	@ParameterizedTest
	@ValueSource(strings = {"eventId", "service", "occurredAt", "level"})
	void rejectsMissingFields(String field) {
		var event = new HashMap<>(VALID_FIELDS);
		event.remove(field);
		assertRejectedField(field, event);
	}

	@ParameterizedTest
	@MethodSource("invalidValues")
	void rejectsInvalidFieldValues(String field, Object value) {
		var event = new HashMap<>(VALID_FIELDS);
		event.put(field, value);
		assertRejectedField(field, event);
	}

	private static Stream<Arguments> invalidValues() {
		return Stream.of(
				Arguments.of("eventId", "not-a-uuid"),
				Arguments.of("service", "   "),
				Arguments.of("service", 42),
				Arguments.of("occurredAt", "2026-01-01T12:00:15"),
				Arguments.of("occurredAt", 1767268815),
				Arguments.of("level", "TRACE"),
				Arguments.of("level", 2));
	}

	private void assertRejectedField(String field, Map<String, Object> event) {
		var failure = assertThrows(IllegalArgumentException.class,
				() -> decoder.decode(jsonMapper.writeValueAsString(event)));
		assertTrue(failure.getMessage().contains(field));
	}

}
