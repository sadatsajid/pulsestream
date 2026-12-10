package dev.pulsestream.streaming;

public record RejectedKafkaEvent(String topic, int partition, long offset, String reason) {
}
