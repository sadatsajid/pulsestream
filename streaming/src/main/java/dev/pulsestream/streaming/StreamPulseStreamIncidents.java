package dev.pulsestream.streaming;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public final class StreamPulseStreamIncidents {

	private StreamPulseStreamIncidents() {
	}

	public static void main(String[] args) throws Exception {
		var settings = System.getenv();
		var source = IncidentPipeline.liveSource(
				settings.getOrDefault("PULSESTREAM_KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
				settings.getOrDefault("PULSESTREAM_KAFKA_TOPIC", "pulsestream.events.v1"),
				settings.getOrDefault("PULSESTREAM_KAFKA_GROUP_ID", "pulsestream-incidents"));
		var environment = StreamExecutionEnvironment.getExecutionEnvironment();
		long checkpointInterval = Long.parseLong(settings.getOrDefault("PULSESTREAM_CHECKPOINT_INTERVAL_MS", "1000"));
		environment.enableCheckpointing(checkpointInterval, CheckpointingMode.EXACTLY_ONCE);
		var stream = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "PulseStream Kafka events");
		var pipeline = IncidentPipeline.process(stream);
		pipeline.incidents()
			.sinkTo(PostgresIncidentSink.fromSettings(settings, "jdbc:postgresql://postgres:5432/pulsestream"))
			.name("Store incidents in PostgreSQL");
		pipeline.rejections().print().name("Report rejected Kafka events");
		environment.execute("Detect PulseStream incidents continuously");
	}

}
