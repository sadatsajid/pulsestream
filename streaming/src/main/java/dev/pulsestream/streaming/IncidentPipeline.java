package dev.pulsestream.streaming;

import java.util.Map;
import java.util.Set;

import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;

record IncidentPipeline(SingleOutputStreamOperator<PulseStreamEvent> events,
		SingleOutputStreamOperator<PulseStreamEvent> uniqueEvents, SingleOutputStreamOperator<ErrorWindowCount> windows,
		SingleOutputStreamOperator<ServiceIncident> incidents) {

	static KafkaSource<KafkaEventRecord> replaySource(String bootstrapServers, TopicPartition partition, long offset,
			long endOffset) {
		return KafkaSource.<KafkaEventRecord>builder()
			.setBootstrapServers(bootstrapServers)
			.setPartitions(Set.of(partition))
			.setStartingOffsets(OffsetsInitializer.offsets(Map.of(partition, offset), OffsetResetStrategy.NONE))
			.setBounded(OffsetsInitializer.offsets(Map.of(partition, endOffset), OffsetResetStrategy.NONE))
			.setDeserializer(new KafkaEventRecord.Deserializer())
			.build();
	}

	static KafkaSource<KafkaEventRecord> liveSource(String bootstrapServers, String topic, String groupId) {
		return KafkaSource.<KafkaEventRecord>builder()
			.setBootstrapServers(bootstrapServers)
			.setTopics(topic)
			.setGroupId(groupId)
			.setStartingOffsets(OffsetsInitializer.earliest())
			.setDeserializer(new KafkaEventRecord.Deserializer())
			.build();
	}

	static IncidentPipeline process(DataStream<KafkaEventRecord> source) {
		var events = source.process(new DecodePulseStreamEvents()).name("Decode PulseStream events");
		var timedEvents = events.assignTimestampsAndWatermarks(ServiceErrorWindows.eventTime());
		var uniqueEvents = timedEvents.keyBy(PulseStreamEvent::eventId)
			.process(new DeduplicatePulseStreamEvents())
			.name("Deduplicate events by ID");
		var windows = ServiceErrorWindows.count(uniqueEvents).name("Count service errors by minute");
		var incidents = ErrorIncidentRule.detect(windows).name("Detect service incidents");
		return new IncidentPipeline(events, uniqueEvents, windows, incidents);
	}

	DataStream<String> diagnostics() {
		var accepted = events.map(event -> "ACCEPTED " + event);
		var duplicates = uniqueEvents.getSideOutput(DeduplicatePulseStreamEvents.DUPLICATES)
			.map(event -> "DUPLICATE eventId=" + event.eventId());
		var counts = windows.map(count -> "ERROR_COUNT " + count);
		var lateErrors = uniqueEvents.getSideOutput(ServiceErrorWindows.LATE_ERRORS)
			.union(windows.getSideOutput(ServiceErrorWindows.LATE_ERRORS))
			.map(event -> "LATE_ERROR " + event);
		return accepted.union(rejections(), counts, duplicates, lateErrors);
	}

	DataStream<String> rejections() {
		return events.getSideOutput(DecodePulseStreamEvents.REJECTED)
			.map(event -> "REJECTED topic=%s partition=%d offset=%d reason=%s".formatted(event.topic(),
					event.partition(), event.offset(), event.reason()));
	}

}
