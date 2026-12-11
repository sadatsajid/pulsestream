package dev.pulsestream.streaming;

import java.io.Serial;
import java.time.Duration;
import java.time.Instant;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.windowing.WindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class ServiceErrorWindows {

	private static final Duration WINDOW_SIZE = Duration.ofMinutes(1);

	static final OutputTag<PulseStreamEvent> LATE_ERRORS = new OutputTag<>("late-errors",
			TypeInformation.of(PulseStreamEvent.class));

	private ServiceErrorWindows() {
	}

	static WatermarkStrategy<PulseStreamEvent> eventTime() {
		return WatermarkStrategy.<PulseStreamEvent>forBoundedOutOfOrderness(Duration.ofSeconds(10))
			.withTimestampAssigner((event, previousTimestamp) -> event.occurredAt().toEpochMilli())
			.withIdleness(Duration.ofSeconds(15));
	}

	static SingleOutputStreamOperator<ErrorWindowCount> count(DataStream<PulseStreamEvent> timedEvents) {
		return timedEvents.filter(event -> event.level() == PulseStreamEvent.Level.ERROR)
			.keyBy(PulseStreamEvent::service)
			.window(TumblingEventTimeWindows.of(WINDOW_SIZE))
			.sideOutputLateData(LATE_ERRORS)
			.aggregate(new CountErrors(), new AddWindowBounds());
	}

	static long windowCloseTimestamp(long eventTimestamp) {
		long size = WINDOW_SIZE.toMillis();
		return TimeWindow.getWindowStartWithOffset(eventTimestamp, 0, size) + size - 1;
	}

	private static final class CountErrors implements AggregateFunction<PulseStreamEvent, Long, Long> {

		@Serial
		private static final long serialVersionUID = 1L;

		@Override
		public Long createAccumulator() {
			return 0L;
		}

		@Override
		public Long add(PulseStreamEvent event, Long count) {
			return count + 1;
		}

		@Override
		public Long getResult(Long count) {
			return count;
		}

		@Override
		public Long merge(Long left, Long right) {
			return left + right;
		}

	}

	private static final class AddWindowBounds implements WindowFunction<Long, ErrorWindowCount, String, TimeWindow> {

		@Serial
		private static final long serialVersionUID = 1L;

		@Override
		public void apply(String service, TimeWindow window, Iterable<Long> counts,
				Collector<ErrorWindowCount> output) {
			output.collect(new ErrorWindowCount(service, Instant.ofEpochMilli(window.getStart()),
					Instant.ofEpochMilli(window.getEnd()), counts.iterator().next()));
		}

	}

}
