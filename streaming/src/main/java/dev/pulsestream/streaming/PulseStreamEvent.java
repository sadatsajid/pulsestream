package dev.pulsestream.streaming;

import java.time.Instant;
import java.util.UUID;

public record PulseStreamEvent(UUID eventId, String service, Instant occurredAt, Level level) {

	public enum Level {

		INFO, WARN, ERROR

	}

}
