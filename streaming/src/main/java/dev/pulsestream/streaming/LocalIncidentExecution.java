package dev.pulsestream.streaming;

import java.nio.file.Path;
import java.time.Duration;

import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

final class LocalIncidentExecution {

	private LocalIncidentExecution() {
	}

	static StreamExecutionEnvironment checkpointed(Path checkpointDirectory) {
		var config = new Configuration();
		config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
		config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDirectory.toAbsolutePath().toUri().toString());
		config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
		config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 1);
		config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(1));

		var environment = StreamExecutionEnvironment.createLocalEnvironment(1, config);
		environment.enableCheckpointing(1000, CheckpointingMode.EXACTLY_ONCE);
		return environment;
	}

}
