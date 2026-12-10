package dev.pulsestream.streaming;

import java.time.Duration;
import java.time.Instant;

final class EventTimestampPolicy {

	private static final Instant END_OF_SUPPORTED_RANGE = Instant.parse("+10000-01-01T00:00:00Z");

	private static final Duration MAX_FUTURE_SKEW = Duration.ofSeconds(5);

	private EventTimestampPolicy() {
	}

	static void validate(Instant occurredAt, Instant appendedAt) {
		if (occurredAt.isBefore(Instant.EPOCH) || !occurredAt.isBefore(END_OF_SUPPORTED_RANGE)) {
			throw new IllegalArgumentException("occurredAt is outside the supported UTC range (1970 through 9999)");
		}
		if (appendedAt == null) {
			throw new IllegalArgumentException("Kafka record has no broker append time");
		}
		if (occurredAt.isAfter(appendedAt.plus(MAX_FUTURE_SKEW))) {
			throw new IllegalArgumentException(
					"occurredAt is more than " + MAX_FUTURE_SKEW.toSeconds() + " seconds ahead of Kafka append time");
		}
	}

}
