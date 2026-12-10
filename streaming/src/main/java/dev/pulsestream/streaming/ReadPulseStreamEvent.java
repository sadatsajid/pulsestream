package dev.pulsestream.streaming;

import java.util.Map;
import java.util.Set;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

public final class ReadPulseStreamEvent {

	private static final TopicPartition EVENTS = new TopicPartition("pulsestream.events.v1", 0);

	private ReadPulseStreamEvent() {
	}

	public static void main(String[] args) throws Exception {
		long offset = readOffset(args);
		var source = KafkaSource.<String>builder()
				.setBootstrapServers("localhost:9092")
				.setPartitions(Set.of(EVENTS))
				.setStartingOffsets(OffsetsInitializer.offsets(Map.of(EVENTS, offset), OffsetResetStrategy.NONE))
				.setBounded(OffsetsInitializer.offsets(Map.of(EVENTS, offset + 1), OffsetResetStrategy.NONE))
				.setValueOnlyDeserializer(new SimpleStringSchema())
				.build();

		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var stream = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "PulseStream Kafka events");
		try (var records = stream.executeAndCollect("Read one PulseStream event")) {
			if (!records.hasNext()) {
				throw new IllegalStateException("No event found at offset " + offset + " in " + EVENTS);
			}
			String event = records.next();
			if (records.hasNext()) {
				throw new IllegalStateException("Expected one event at offset " + offset + " in " + EVENTS);
			}
			System.out.println(event);
		}
	}

	private static long readOffset(String[] args) {
		if (args.length == 1) {
			try {
				long offset = Long.parseLong(args[0]);
				if (offset >= 0 && offset < Long.MAX_VALUE) {
					return offset;
				}
			}
			catch (NumberFormatException ignored) {
				// Report the Maven argument alongside the allowed offset range.
			}
		}
		throw new IllegalArgumentException("Set -Devent.offset to a non-negative Kafka offset below " + Long.MAX_VALUE);
	}

}
