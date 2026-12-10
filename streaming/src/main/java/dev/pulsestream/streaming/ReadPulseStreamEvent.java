package dev.pulsestream.streaming;

import java.util.Map;
import java.util.Set;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

public final class ReadPulseStreamEvent {

	private ReadPulseStreamEvent() {
	}

	public static void main(String[] args) throws Exception {
		if (args.length != 4) {
			throw new IllegalArgumentException("Expected a topic, partition, start offset, and end offset");
		}
		var partition = new TopicPartition(args[0], (int) readNumber(args[1], "event.partition", Integer.MAX_VALUE));
		long offset = readNumber(args[2], "event.offset", Long.MAX_VALUE - 1);
		long endOffset = "next".equals(args[3]) ? offset + 1
				: readNumber(args[3], "event.end-offset", Long.MAX_VALUE - 1);
		if (endOffset <= offset) {
			throw new IllegalArgumentException("-Devent.end-offset must be greater than -Devent.offset");
		}
		var source = KafkaSource.<KafkaEventRecord>builder()
			.setBootstrapServers("localhost:9092")
			.setPartitions(Set.of(partition))
			.setStartingOffsets(OffsetsInitializer.offsets(Map.of(partition, offset), OffsetResetStrategy.NONE))
			.setBounded(OffsetsInitializer.offsets(Map.of(partition, endOffset), OffsetResetStrategy.NONE))
			.setDeserializer(new KafkaEventRecord.Deserializer())
			.build();

		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var stream = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "PulseStream Kafka events");
		var events = stream.process(new DecodePulseStreamEvents()).name("Decode PulseStream events");
		var accepted = events.map(event -> "ACCEPTED " + event);
		var rejected = events.getSideOutput(DecodePulseStreamEvents.REJECTED)
			.map(event -> "REJECTED topic=%s partition=%d offset=%d reason=%s".formatted(event.topic(),
					event.partition(), event.offset(), event.reason()));
		var timedEvents = events.assignTimestampsAndWatermarks(ServiceErrorWindows.eventTime());
		var uniqueEvents = timedEvents.keyBy(PulseStreamEvent::eventId)
			.process(new DeduplicatePulseStreamEvents())
			.name("Deduplicate events by ID");
		var duplicates = uniqueEvents.getSideOutput(DeduplicatePulseStreamEvents.DUPLICATES)
			.map(event -> "DUPLICATE eventId=" + event.eventId());
		var windows = ServiceErrorWindows.count(uniqueEvents).name("Count service errors by minute");
		var counts = windows.map(count -> "ERROR_COUNT " + count);
		var incidentEvents = ErrorIncidentRule.detect(windows).name("Detect service incidents");
		var settings = System.getenv();
		incidentEvents
			.sinkTo(new PostgresIncidentSink(
					settings.getOrDefault("PULSESTREAM_DB_URL", "jdbc:postgresql://localhost:55432/pulsestream"),
					settings.getOrDefault("PULSESTREAM_DB_USER", "pulsestream"),
					settings.getOrDefault("PULSESTREAM_DB_PASSWORD", "pulsestream")))
			.name("Store incidents in PostgreSQL");
		var incidents = incidentEvents.map(incident -> "INCIDENT " + incident);
		var lateErrors = uniqueEvents.getSideOutput(ServiceErrorWindows.LATE_ERRORS)
			.union(windows.getSideOutput(ServiceErrorWindows.LATE_ERRORS))
			.map(event -> "LATE_ERROR " + event);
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

	private static long readNumber(String value, String property, long maximum) {
		try {
			long number = Long.parseLong(value);
			if (number >= 0 && number <= maximum) {
				return number;
			}
		}
		catch (NumberFormatException ignored) {
			// Report the invalid Maven property and its allowed range below.
		}
		throw new IllegalArgumentException("Set -D" + property + " to an integer from 0 through " + maximum);
	}

}
