package dev.pulsestream.streaming;

import java.nio.file.Path;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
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
		var source = IncidentPipeline.replaySource("localhost:9092", partition, offset, endOffset);

		var settings = System.getenv();
		var checkpointDirectory = Path.of(settings.getOrDefault("PULSESTREAM_CHECKPOINT_DIR", "target/checkpoints"));
		var environment = LocalIncidentExecution.checkpointed(checkpointDirectory);
		var stream = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "PulseStream Kafka events");
		var pipeline = IncidentPipeline.process(stream);
		pipeline.incidents()
			.sinkTo(new PostgresIncidentSink(
					settings.getOrDefault("PULSESTREAM_DB_URL", "jdbc:postgresql://localhost:55432/pulsestream"),
					settings.getOrDefault("PULSESTREAM_DB_USER", "pulsestream"),
					settings.getOrDefault("PULSESTREAM_DB_PASSWORD", "pulsestream")))
			.name("Store incidents in PostgreSQL");
		var incidents = pipeline.incidents().map(incident -> "INCIDENT " + incident);
		try (var records = pipeline.diagnostics().union(incidents).executeAndCollect("Detect PulseStream incidents")) {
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
