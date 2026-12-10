package dev.pulsestream.streaming;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Set;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(30)
class DecodePulseStreamEventsTests {

	@Test
	void includesTheExactKafkaLocationForEachRejectedRecord() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var appendedAt = Instant.parse("2026-01-01T12:00:00Z");
		String topic = "pulsestream.decode-test";
		String valid = """
				{"eventId":"7acb8eaa-8649-4c8f-a0d7-6ac526320f95","service":"payments-api",
				"occurredAt":"2026-01-01T12:00:00Z","level":"ERROR"}
				""";
		String skewed = valid.replace("12:00:00Z", "12:10:00Z");
		var decoded = environment
			.fromData(new KafkaEventRecord(topic, 2, 73L, "{", appendedAt),
					new KafkaEventRecord(topic, 2, 74L, valid, appendedAt),
					new KafkaEventRecord(topic, 2, 75L, skewed, appendedAt))
			.process(new DecodePulseStreamEvents());

		var actual = new ArrayList<RejectedKafkaEvent>();
		try (var records = decoded.getSideOutput(DecodePulseStreamEvents.REJECTED).executeAndCollect()) {
			records.forEachRemaining(actual::add);
		}

		assertEquals(2, actual.size());
		assertEquals(Set.of(new RejectedKafkaEvent(topic, 2, 73L, "Malformed JSON"),
				new RejectedKafkaEvent(topic, 2, 75L, "occurredAt is more than 5 seconds ahead of Kafka append time")),
				Set.copyOf(actual));
	}

}
