package dev.pulsestream.streaming;

import java.io.Serial;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class DecodePulseStreamEvents extends ProcessFunction<KafkaEventRecord, PulseStreamEvent> {

	static final OutputTag<String> REJECTED = new OutputTag<>("rejected-events", Types.STRING);

	@Serial
	private static final long serialVersionUID = 1L;

	private transient PulseStreamEventDecoder decoder;

	@Override
	public void open(OpenContext context) {
		decoder = new PulseStreamEventDecoder();
	}

	@Override
	public void processElement(KafkaEventRecord record, Context context, Collector<PulseStreamEvent> output) {
		PulseStreamEvent event;
		try {
			if (record.payload() == null) {
				throw new IllegalArgumentException("Kafka record has no JSON value");
			}
			event = decoder.decode(record.payload());
			EventTimestampPolicy.validate(event.occurredAt(), record.appendedAt());
		}
		catch (IllegalArgumentException failure) {
			context.output(REJECTED, failure.getMessage());
			return;
		}

		output.collect(event);
	}

}
