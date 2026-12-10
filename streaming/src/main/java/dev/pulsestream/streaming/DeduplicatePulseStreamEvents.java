package dev.pulsestream.streaming;

import java.io.Serial;
import java.util.UUID;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class DeduplicatePulseStreamEvents extends KeyedProcessFunction<UUID, PulseStreamEvent, PulseStreamEvent> {

	static final OutputTag<PulseStreamEvent> DUPLICATES = new OutputTag<>("duplicate-events",
			TypeInformation.of(PulseStreamEvent.class));

	@Serial
	private static final long serialVersionUID = 1L;

	private transient ValueState<Boolean> seen;

	@Override
	public void open(OpenContext context) {
		seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen-event-id", Boolean.class));
	}

	@Override
	public void processElement(PulseStreamEvent event, Context context, Collector<PulseStreamEvent> output)
			throws Exception {
		long closesAt = ServiceErrorWindows.windowCloseTimestamp(context.timestamp());
		if (context.timerService().currentWatermark() >= closesAt) {
			// The downstream watermark may lag, so prevent expired records from reaching
			// the count here.
			if (event.level() == PulseStreamEvent.Level.ERROR) {
				context.output(ServiceErrorWindows.LATE_ERRORS, event);
			}
			return;
		}
		if (Boolean.TRUE.equals(seen.value())) {
			context.output(DUPLICATES, event);
			return;
		}

		seen.update(true);
		context.timerService().registerEventTimeTimer(closesAt);
		output.collect(event);
	}

	@Override
	public void onTimer(long timestamp, OnTimerContext context, Collector<PulseStreamEvent> output) throws Exception {
		seen.clear();
	}

}
