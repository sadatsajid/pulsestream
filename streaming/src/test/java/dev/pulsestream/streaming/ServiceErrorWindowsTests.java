package dev.pulsestream.streaming;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static dev.pulsestream.streaming.PulseStreamEvent.Level.ERROR;
import static dev.pulsestream.streaming.PulseStreamEvent.Level.INFO;
import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(30)
class ServiceErrorWindowsTests {

	@Test
	void countsErrorsPerServiceWithAnExclusiveMinuteEnd() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var events = environment.fromData(event("payments-api", "2026-01-01T12:00:00Z", ERROR),
				event("payments-api", "2026-01-01T12:00:20Z", INFO),
				event("inventory-api", "2026-01-01T12:00:30Z", ERROR),
				event("payments-api", "2026-01-01T12:00:59.999Z", ERROR),
				event("payments-api", "2026-01-01T12:01:00Z", ERROR));
		var windows = ServiceErrorWindows.count(events.assignTimestampsAndWatermarks(ServiceErrorWindows.eventTime()));

		var actual = collect(windows);

		assertEquals(3, actual.size());
		assertEquals(
				Set.of(new ErrorWindowCount("payments-api", instant("12:00:00"), instant("12:01:00"), 2),
						new ErrorWindowCount("inventory-api", instant("12:00:00"), instant("12:01:00"), 1),
						new ErrorWindowCount("payments-api", instant("12:01:00"), instant("12:02:00"), 1)),
				Set.copyOf(actual));
	}

	@Test
	void includesOutOfOrderErrorsUntilTheWatermarkClosesTheirWindow() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		environment.getConfig().setAutoWatermarkInterval(0);
		var lateError = event("payments-api", "2026-01-01T12:00:59Z", ERROR);
		var events = environment.fromData(event("payments-api", "2026-01-01T12:00:58Z", ERROR),
				event("payments-api", "2026-01-01T12:01:04Z", ERROR),
				event("payments-api", "2026-01-01T12:00:56Z", ERROR),
				event("payments-api", "2026-01-01T12:01:12Z", INFO), lateError);
		var windows = ServiceErrorWindows.count(events.assignTimestampsAndWatermarks(watermarkAfterEachEvent()));
		var counts = windows.map(ErrorWindowCount::toString);
		var late = windows.getSideOutput(ServiceErrorWindows.LATE_ERRORS).map(event -> "LATE " + event.eventId());

		var actual = collect(counts.union(late));

		assertEquals(3, actual.size());
		assertEquals(
				Set.of(new ErrorWindowCount("payments-api", instant("12:00:00"), instant("12:01:00"), 2).toString(),
						new ErrorWindowCount("payments-api", instant("12:01:00"), instant("12:02:00"), 1).toString(),
						"LATE " + lateError.eventId()),
				Set.copyOf(actual));
	}

	@Test
	void countsDistinctIdsEvenWhenTheOtherFieldsMatch() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var original = event("payments-api", "2026-01-01T12:00:20Z", ERROR);
		var distinct = event("payments-api", "2026-01-01T12:00:20Z", ERROR);
		var unique = environment.fromData(original, distinct, original, original)
			.assignTimestampsAndWatermarks(ServiceErrorWindows.eventTime())
			.keyBy(PulseStreamEvent::eventId)
			.process(new DeduplicatePulseStreamEvents());
		var counts = ServiceErrorWindows.count(unique).map(ErrorWindowCount::toString);
		var duplicates = unique.getSideOutput(DeduplicatePulseStreamEvents.DUPLICATES)
			.map(event -> "DUPLICATE " + event.eventId());

		var actual = collect(counts.union(duplicates));

		assertEquals(3, actual.size());
		assertEquals(2, actual.stream().filter(("DUPLICATE " + original.eventId())::equals).count());
		assertEquals(
				List.of(new ErrorWindowCount("payments-api", instant("12:00:00"), instant("12:01:00"), 2).toString()),
				actual.stream().filter(value -> !value.startsWith("DUPLICATE ")).toList());
	}

	@Test
	void treatsARetryAfterWindowClosureAsLate() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		environment.getConfig().setAutoWatermarkInterval(0);
		var original = event("payments-api", "2026-01-01T12:00:58Z", ERROR);
		var unique = environment
			.fromData(original, event("payments-api", "2026-01-01T12:01:04Z", ERROR),
					event("payments-api", "2026-01-01T12:01:12Z", INFO), original)
			.assignTimestampsAndWatermarks(watermarkAfterEachEvent())
			.keyBy(PulseStreamEvent::eventId)
			.process(new DeduplicatePulseStreamEvents());
		var counts = ServiceErrorWindows.count(unique).map(ErrorWindowCount::toString);
		var late = unique.getSideOutput(ServiceErrorWindows.LATE_ERRORS).map(event -> "LATE " + event.eventId());

		var actual = collect(counts.union(late));

		assertEquals(3, actual.size());
		assertEquals(
				Set.of(new ErrorWindowCount("payments-api", instant("12:00:00"), instant("12:01:00"), 1).toString(),
						new ErrorWindowCount("payments-api", instant("12:01:00"), instant("12:02:00"), 1).toString(),
						"LATE " + original.eventId()),
				Set.copyOf(actual));
	}

	@Test
	void rejectsBadTimestampsBeforeTheyCanCloseAnotherServicesWindow() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		environment.getConfig().setAutoWatermarkInterval(0);
		var appendedAt = instant("12:00:05");
		var decoded = environment
			.fromData(kafkaRecord(event("payments-api", "2026-01-01T12:00:01Z", ERROR), appendedAt),
					kafkaRecord(event("payments-api", "2026-01-01T12:00:02Z", ERROR), appendedAt),
					kafkaRecord(event("payments-api", "2026-01-01T12:00:03Z", ERROR), appendedAt),
					kafkaRecord(event("payments-api", "2026-01-01T12:00:04Z", ERROR), appendedAt),
					kafkaRecord(event("inventory-api", "2026-01-01T12:10:00Z", INFO), appendedAt),
					kafkaRecord(new PulseStreamEvent(UUID.randomUUID(), "inventory-api", Instant.MAX, ERROR),
							appendedAt),
					kafkaRecord(event("payments-api", "2026-01-01T12:00:05Z", ERROR), appendedAt))
			.process(new DecodePulseStreamEvents());
		var unique = decoded.assignTimestampsAndWatermarks(watermarkAfterEachEvent())
			.keyBy(PulseStreamEvent::eventId)
			.process(new DeduplicatePulseStreamEvents());
		var windows = ServiceErrorWindows.count(unique);
		var incidents = ErrorIncidentRule.detect(windows).map(ServiceIncident::toString);
		var rejected = decoded.getSideOutput(DecodePulseStreamEvents.REJECTED).map(RejectedKafkaEvent::reason);
		var late = unique.getSideOutput(ServiceErrorWindows.LATE_ERRORS)
			.union(windows.getSideOutput(ServiceErrorWindows.LATE_ERRORS))
			.map(event -> "LATE " + event.eventId());

		var actual = collect(incidents.union(rejected, late));

		assertEquals(3, actual.size());
		assertEquals(Set.of(new ServiceIncident("payments-api", instant("12:00:00"), instant("12:01:00"), 5).toString(),
				"occurredAt is more than 5 seconds ahead of Kafka append time",
				"occurredAt is outside the supported UTC range (1970 through 9999)"), Set.copyOf(actual));
	}

	private static KafkaEventRecord kafkaRecord(PulseStreamEvent event, Instant appendedAt) {
		String json = """
				{"eventId":"%s","service":"%s","occurredAt":"%s","level":"%s"}
				""".formatted(event.eventId(), event.service(), event.occurredAt(), event.level());
		return new KafkaEventRecord("pulsestream.window-test", 0, 0, json, appendedAt);
	}

	private static <T> List<T> collect(DataStream<T> stream) throws Exception {
		var output = new ArrayList<T>();
		try (var records = stream.executeAndCollect()) {
			records.forEachRemaining(output::add);
		}
		return output;
	}

	private static WatermarkStrategy<PulseStreamEvent> watermarkAfterEachEvent() {
		// Use the job's generator without depending on the wall-clock timer.
		var eventTime = ServiceErrorWindows.eventTime();
		WatermarkStrategy<PulseStreamEvent> perEvent = context -> {
			var generator = eventTime.createWatermarkGenerator(context);
			return new WatermarkGenerator<>() {
				@Override
				public void onEvent(PulseStreamEvent event, long timestamp, WatermarkOutput output) {
					generator.onEvent(event, timestamp, output);
					generator.onPeriodicEmit(output);
				}

				@Override
				public void onPeriodicEmit(WatermarkOutput output) {
				}
			};
		};
		return perEvent.withTimestampAssigner(eventTime::createTimestampAssigner);
	}

	private static PulseStreamEvent event(String service, String occurredAt, PulseStreamEvent.Level level) {
		return new PulseStreamEvent(UUID.randomUUID(), service, Instant.parse(occurredAt), level);
	}

	private static Instant instant(String time) {
		return Instant.parse("2026-01-01T" + time + "Z");
	}

}
