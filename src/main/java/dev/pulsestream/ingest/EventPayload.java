package dev.pulsestream.ingest;

import java.time.Instant;
import java.util.UUID;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import tools.jackson.databind.annotation.JsonDeserialize;
import tools.jackson.databind.util.StdConverter;

record EventPayload(
		@NotNull UUID eventId,
		@NotBlank String service,
		@NotNull @JsonDeserialize(converter = IsoInstant.class) Instant occurredAt,
		@NotNull Level level) {

	enum Level {
		INFO, WARN, ERROR
	}

	static final class IsoInstant extends StdConverter<String, Instant> {

		@Override
		public Instant convert(String value) {
			return Instant.parse(value);
		}

	}

}
