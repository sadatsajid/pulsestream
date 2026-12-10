package dev.pulsestream.streaming;

import java.time.DateTimeException;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Function;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

final class PulseStreamEventDecoder {

	private final JsonMapper jsonMapper = JsonMapper.builder()
			.enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
			.build();

	PulseStreamEvent decode(String payload) {
		JsonNode json;
		try {
			json = jsonMapper.readTree(payload);
		}
		catch (JacksonException failure) {
			throw new IllegalArgumentException("Malformed JSON", failure);
		}
		if (json == null || !json.isObject()) {
			throw new IllegalArgumentException("Expected a JSON object");
		}

		return new PulseStreamEvent(
				parseField(json, "eventId", UUID::fromString),
				requiredText(json, "service"),
				parseField(json, "occurredAt", Instant::parse),
				parseField(json, "level", PulseStreamEvent.Level::valueOf));
	}

	private static <T> T parseField(JsonNode json, String field, Function<String, T> convert) {
		String text = requiredText(json, field);
		try {
			return convert.apply(text);
		}
		catch (IllegalArgumentException | DateTimeException failure) {
			throw new IllegalArgumentException("Invalid " + field, failure);
		}
	}

	private static String requiredText(JsonNode json, String field) {
		JsonNode value = json.get(field);
		if (value == null || !value.isTextual() || value.asString().isBlank()) {
			throw new IllegalArgumentException("Expected nonblank text for " + field);
		}
		return value.asString();
	}

}
