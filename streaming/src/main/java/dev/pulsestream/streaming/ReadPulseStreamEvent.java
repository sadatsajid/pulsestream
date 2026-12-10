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

	private ReadPulseStreamEvent() {
	}

	public static void main(String[] args) throws Exception {
		if (args.length != 3) {
			throw new IllegalArgumentException("Expected a topic, start offset, and end offset");
		}
		var partition = new TopicPartition(args[0], 0);
		long offset = readOffset(args[1], "event.offset");
		long endOffset = "next".equals(args[2]) ? offset + 1 : readOffset(args[2], "event.end-offset");
		if (endOffset <= offset) {
			throw new IllegalArgumentException("-Devent.end-offset must be greater than -Devent.offset");
		}
		var source = KafkaSource.<String>builder()
				.setBootstrapServers("localhost:9092")
				.setPartitions(Set.of(partition))
				.setStartingOffsets(OffsetsInitializer.offsets(Map.of(partition, offset), OffsetResetStrategy.NONE))
				.setBounded(OffsetsInitializer.offsets(Map.of(partition, endOffset), OffsetResetStrategy.NONE))
				.setValueOnlyDeserializer(new SimpleStringSchema())
				.build();

		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var stream = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "PulseStream Kafka events");
		var events = stream.process(new DecodePulseStreamEvents()).name("Decode PulseStream events");
		var accepted = events.map(event -> "ACCEPTED " + event);
		var rejected = events.getSideOutput(DecodePulseStreamEvents.REJECTED).map(reason -> "REJECTED " + reason);
		var timedEvents = events.assignTimestampsAndWatermarks(ServiceErrorWindows.eventTime());
		var uniqueEvents = timedEvents.keyBy(PulseStreamEvent::eventId)
				.process(new DeduplicatePulseStreamEvents()).name("Deduplicate events by ID");
		var duplicates = uniqueEvents.getSideOutput(DeduplicatePulseStreamEvents.DUPLICATES)
				.map(event -> "DUPLICATE eventId=" + event.eventId());
		var windows = ServiceErrorWindows.count(uniqueEvents).name("Count service errors by minute");
		var counts = windows.map(count -> "ERROR_COUNT " + count);
		var incidents = ErrorIncidentRule.detect(windows).name("Detect service incidents")
				.map(incident -> "INCIDENT " + incident);
		var lateErrors = uniqueEvents.getSideOutput(ServiceErrorWindows.LATE_ERRORS)
				.union(windows.getSideOutput(ServiceErrorWindows.LATE_ERRORS)).map(event -> "LATE_ERROR " + event);
		try (var records = accepted.union(rejected, counts, incidents, duplicates, lateErrors)
				.executeAndCollect("Detect PulseStream incidents")) {
			if (!records.hasNext()) {
				throw new IllegalStateException("No event found at offset " + offset + " in " + partition);
			}
			while (records.hasNext()) {
				System.out.println(records.next());
			}
		}
	}

	private static long readOffset(String value, String property) {
		try {
			long offset = Long.parseLong(value);
			if (offset >= 0 && offset < Long.MAX_VALUE) {
				return offset;
			}
		}
		catch (NumberFormatException ignored) {
			// Report the Maven argument alongside the allowed offset range.
		}
		throw new IllegalArgumentException("Set -D" + property + " to a non-negative Kafka offset below " + Long.MAX_VALUE);
	}

}
