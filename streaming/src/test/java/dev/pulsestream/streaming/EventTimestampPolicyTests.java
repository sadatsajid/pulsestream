package dev.pulsestream.streaming;

import java.time.Instant;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EventTimestampPolicyTests {

	private static final Instant APPENDED_AT = Instant.parse("2026-01-01T12:00:00Z");

	@ParameterizedTest
	@ValueSource(strings = { "1970-01-01T00:00:00Z", "2026-01-01T12:00:05Z" })
	void acceptsHistoricalEventsAndTheExactSkewLimit(String timestamp) {
		EventTimestampPolicy.validate(Instant.parse(timestamp), APPENDED_AT);
	}

	@Test
	void acceptsTheLastInstantOfTheSupportedCalendarRange() {
		var timestamp = Instant.parse("9999-12-31T23:59:59.999999999Z");
		EventTimestampPolicy.validate(timestamp, timestamp);
	}

	@ParameterizedTest
	@ValueSource(strings = { "2026-01-01T12:00:05.001Z", "2026-01-01T12:10:00Z" })
	void rejectsEventsAheadOfTheSkewLimit(String timestamp) {
		var failure = assertThrows(IllegalArgumentException.class,
				() -> EventTimestampPolicy.validate(Instant.parse(timestamp), APPENDED_AT));
		assertEquals("occurredAt is more than 5 seconds ahead of Kafka append time", failure.getMessage());
	}

	@ParameterizedTest
	@ValueSource(
			strings = { "1969-12-31T23:59:59.999Z", "+10000-01-01T00:00:00Z", "+1000000000-12-31T23:59:59.999999999Z" })
	void rejectsTimestampsOutsideTheSupportedRange(String timestamp) {
		var failure = assertThrows(IllegalArgumentException.class,
				() -> EventTimestampPolicy.validate(Instant.parse(timestamp), APPENDED_AT));
		assertEquals("occurredAt is outside the supported UTC range (1970 through 9999)", failure.getMessage());
	}

	@Test
	void requiresBrokerAppendTime() {
		var failure = assertThrows(IllegalArgumentException.class,
				() -> EventTimestampPolicy.validate(APPENDED_AT, null));
		assertEquals("Kafka record has no broker append time", failure.getMessage());
	}

}
