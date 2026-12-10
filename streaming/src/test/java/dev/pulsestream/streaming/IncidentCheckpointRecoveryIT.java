package dev.pulsestream.streaming;

import java.io.IOException;
import java.io.Serial;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.CheckpointListener;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
@Timeout(75)
class IncidentCheckpointRecoveryIT {

	private static final String TOPIC = "pulsestream.checkpoint-it.v1";

	private static final int PREFIX_SIZE = 8;

	private static final int END_OFFSET = 13;

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

	@Container
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.7-alpine")
		.withInitScript("db/001-create-incidents.sql");

	// The embedded MiniCluster and the test run in the same JVM.
	private static volatile RecoveryDrill drill;

	@TempDir
	private Path checkpoints;

	@Test
	void restoresKafkaAndFlinkStateAfterTheDatabaseCommittedAnIncident() throws Exception {
		drill = new RecoveryDrill();
		createTopic();
		try (var producer = new KafkaProducer<String, String>(Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
				KAFKA.getBootstrapServers(), ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
				ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class, ProducerConfig.ACKS_CONFIG,
				"all"))) {
			var prefix = new ArrayList<String>();
			for (int second = 1; second <= 4; second++) {
				String timestamp = "2026-01-01T12:00:0%dZ".formatted(second);
				prefix.add(event(second, "payments-api", timestamp, "ERROR"));
				prefix.add(event(10 + second, "inventory-api", timestamp, "ERROR"));
			}
			publish(producer, prefix);

			var environment = LocalIncidentExecution.checkpointed(checkpoints);
			var source = IncidentPipeline.replaySource(KAFKA.getBootstrapServers(), new TopicPartition(TOPIC, 0), 0,
					END_OFFSET);
			var observed = environment
				.fromSource(source, WatermarkStrategy.noWatermarks(), "Recovery test Kafka events")
				.map(new ObserveCheckpoint());
			var postgres = new PostgresIncidentSink(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
					POSTGRES.getPassword());
			IncidentPipeline.process(observed).incidents().sinkTo(new FailAfterFirstCommit(postgres));
			var job = environment.executeAsync("Recover PulseStream incidents from a checkpoint");
			var result = job.getJobExecutionResult();
			try {
				long completed = drill.prefixCheckpoint.get(25, TimeUnit.SECONDS);
				publish(producer,
						List.of(prefix.getFirst(), event(5, "payments-api", "2026-01-01T12:00:05Z", "ERROR"),
								event(15, "inventory-api", "2026-01-01T12:00:05Z", "ERROR"),
								event(20, "payments-api", "2026-01-01T12:01:12Z", "INFO")));
				var failed = drill.firstCommit.get(20, TimeUnit.SECONDS);
				publish(producer, List.of(event(21, "payments-api", "2026-01-01T12:01:13Z", "INFO")));
				result.get(25, TimeUnit.SECONDS);

				var restored = drill.restored.get(1, TimeUnit.SECONDS);
				assertTrue(restored.checkpointId() >= completed);
				assertTrue(restored.lastOffset() >= PREFIX_SIZE - 1);
				assertEquals(restored.lastOffset() + 1, drill.firstRestoredRead.get());
				assertEquals(2, Collections.frequency(drill.commits, failed));

				var start = Instant.parse("2026-01-01T12:00:00Z");
				var end = start.plusSeconds(60);
				assertEquals(List.of(new ServiceIncident("inventory-api", start, end, 5),
						new ServiceIncident("payments-api", start, end, 5)), storedIncidents());
			}
			finally {
				if (!result.isDone()) {
					job.cancel().get(8, TimeUnit.SECONDS);
				}
			}
		}
	}

	private static void createTopic() throws Exception {
		var topic = new NewTopic(TOPIC, 1, (short) 1)
			.configs(Map.of(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, "LogAppendTime"));
		try (var admin = Admin
			.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
			admin.createTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
		}
	}

	private static void publish(KafkaProducer<String, String> producer, List<String> records) throws Exception {
		for (String record : records) {
			producer.send(new ProducerRecord<>(TOPIC, record)).get(10, TimeUnit.SECONDS);
		}
	}

	private static String event(long id, String service, String timestamp, String level) {
		return """
				{"eventId":"%s","service":"%s","occurredAt":"%s","level":"%s"}
				""".formatted(new UUID(0, id), service, timestamp, level);
	}

	private static List<ServiceIncident> storedIncidents() throws Exception {
		var incidents = new ArrayList<ServiceIncident>();
		try (var connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
				POSTGRES.getPassword());
				var statement = connection.createStatement();
				var rows = statement.executeQuery("""
						SELECT service, window_start, window_end, error_count
						FROM incidents
						ORDER BY service, window_start
						""")) {
			while (rows.next()) {
				incidents.add(new ServiceIncident(rows.getString("service"),
						rows.getObject("window_start", OffsetDateTime.class).toInstant(),
						rows.getObject("window_end", OffsetDateTime.class).toInstant(), rows.getLong("error_count")));
			}
		}
		return incidents;
	}

	private record RestoredPosition(long checkpointId, long lastOffset) {
	}

	private static final class RecoveryDrill {

		private final CompletableFuture<Long> prefixCheckpoint = new CompletableFuture<>();

		private final CompletableFuture<RestoredPosition> restored = new CompletableFuture<>();

		private final CompletableFuture<ServiceIncident> firstCommit = new CompletableFuture<>();

		private final AtomicLong firstRestoredRead = new AtomicLong(-1);

		private final ConcurrentLinkedQueue<ServiceIncident> commits = new ConcurrentLinkedQueue<>();

	}

	private static final class ObserveCheckpoint extends RichMapFunction<KafkaEventRecord, KafkaEventRecord>
			implements CheckpointedFunction, CheckpointListener {

		@Serial
		private static final long serialVersionUID = 1L;

		private transient ListState<Long> offsetState;

		private long lastOffset = -1;

		private long prefixSnapshot = -1;

		private boolean restored;

		@Override
		public KafkaEventRecord map(KafkaEventRecord record) {
			if (restored) {
				drill.firstRestoredRead.compareAndSet(-1, record.offset());
			}
			lastOffset = record.offset();
			return record;
		}

		@Override
		public void initializeState(FunctionInitializationContext context) throws Exception {
			offsetState = context.getOperatorStateStore()
				.getListState(new ListStateDescriptor<>("test-offset", Long.class));
			restored = context.isRestored();
			if (restored) {
				lastOffset = offsetState.get().iterator().next();
				drill.restored
					.complete(new RestoredPosition(context.getRestoredCheckpointId().orElseThrow(), lastOffset));
			}
		}

		@Override
		public void snapshotState(FunctionSnapshotContext context) throws Exception {
			offsetState.update(List.of(lastOffset));
			if (prefixSnapshot < 0 && lastOffset == PREFIX_SIZE - 1) {
				prefixSnapshot = context.getCheckpointId();
			}
		}

		@Override
		public void notifyCheckpointComplete(long checkpointId) {
			if (prefixSnapshot >= 0 && checkpointId >= prefixSnapshot) {
				drill.prefixCheckpoint.complete(checkpointId);
			}
		}

	}

	private static final class FailAfterFirstCommit implements Sink<ServiceIncident> {

		@Serial
		private static final long serialVersionUID = 1L;

		private final PostgresIncidentSink delegate;

		FailAfterFirstCommit(PostgresIncidentSink delegate) {
			this.delegate = delegate;
		}

		@Override
		public SinkWriter<ServiceIncident> createWriter(WriterInitContext context) throws IOException {
			var writer = delegate.createWriter(context);
			return new SinkWriter<>() {
				@Override
				public void write(ServiceIncident incident, Context writerContext)
						throws IOException, InterruptedException {
					writer.write(incident, writerContext);
					drill.commits.add(incident);
					if (drill.firstCommit.complete(incident)) {
						throw new IOException("Injected failure after PostgreSQL committed an incident");
					}
				}

				@Override
				public void flush(boolean endOfInput) throws IOException, InterruptedException {
					writer.flush(endOfInput);
				}

				@Override
				public void close() throws Exception {
					writer.close();
				}
			};
		}

	}

}
