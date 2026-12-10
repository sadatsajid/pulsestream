package dev.pulsestream.streaming;

import java.time.Instant;

public record ErrorWindowCount(String service, Instant windowStart, Instant windowEnd, long count) {
}
