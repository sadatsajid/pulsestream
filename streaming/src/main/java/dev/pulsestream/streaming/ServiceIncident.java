package dev.pulsestream.streaming;

import java.time.Instant;

public record ServiceIncident(String service, Instant windowStart, Instant windowEnd, long errorCount) {
}
