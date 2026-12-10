package dev.pulsestream.streaming;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Set;
import java.util.UUID;

import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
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
		var events = environment.fromData(
				event("payments-api", "2026-01-01T12:00:00Z", ERROR),
				event("payments-api", "2026-01-01T12:00:20Z", INFO),
				event("inventory-api", "2026-01-01T12:00:30Z", ERROR),
				event("payments-api", "2026-01-01T12:00:59.999Z", ERROR),
				event("payments-api", "2026-01-01T12:01:00Z", ERROR));
		var windows = ServiceErrorWindows.count(events.assignTimestampsAndWatermarks(ServiceErrorWindows.eventTime()));

		var actual = new ArrayList<ErrorWindowCount>();
		try (var results = windows.executeAndCollect()) {
			results.forEachRemaining(actual::add);
		}

		assertEquals(3, actual.size());
		assertEquals(Set.of(
				new ErrorWindowCount("payments-api", instant("12:00:00"), instant("12:01:00"), 2),
				new ErrorWindowCount("inventory-api", instant("12:00:00"), instant("12:01:00"), 1),
				new ErrorWindowCount("payments-api", instant("12:01:00"), instant("12:02:00"), 1)),
				Set.copyOf(actual));
	}

	@Test
	void includesOutOfOrderErrorsUntilTheWatermarkClosesTheirWindow() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		environment.getConfig().setAutoWatermarkInterval(0);
		var lateError = event("payments-api", "2026-01-01T12:00:59Z", ERROR);
		var events = environment.fromData(
				event("payments-api", "2026-01-01T12:00:58Z", ERROR),
				event("payments-api", "2026-01-01T12:01:04Z", ERROR),
				event("payments-api", "2026-01-01T12:00:56Z", ERROR),
				event("payments-api", "2026-01-01T12:01:12Z", INFO),
				lateError);
		var windows = ServiceErrorWindows.count(events.assignTimestampsAndWatermarks(watermarkAfterEachEvent()));
		var counts = windows.map(ErrorWindowCount::toString);
		var late = windows.getSideOutput(ServiceErrorWindows.LATE_ERRORS).map(event -> "LATE " + event.eventId());

		var actual = new ArrayList<String>();
		try (var results = counts.union(late).executeAndCollect()) {
			results.forEachRemaining(actual::add);
		}

		assertEquals(3, actual.size());
		assertEquals(Set.of(
				new ErrorWindowCount("payments-api", instant("12:00:00"), instant("12:01:00"), 2).toString(),
				new ErrorWindowCount("payments-api", instant("12:01:00"), instant("12:02:00"), 1).toString(),
				"LATE " + lateError.eventId()), Set.copyOf(actual));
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
