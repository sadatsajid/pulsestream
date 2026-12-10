package dev.pulsestream.ingest;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.SpringBootTest.WebEnvironment;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest(webEnvironment = WebEnvironment.RANDOM_PORT, properties = "server.address=127.0.0.1")
@Testcontainers
class KafkaPublicationIT {

	private static final String TOPIC = "pulsestream.publication-it.v1";

	private static final Duration TIMEOUT = Duration.ofSeconds(10);

	@Container
	static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.4.0");

	@Autowired
	private KafkaTemplate<String, String> kafkaTemplate;

	@Autowired
	private JsonMapper jsonMapper;

	@LocalServerPort
	private int port;

	@DynamicPropertySource
	static void kafkaProperties(DynamicPropertyRegistry registry) {
		registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
		registry.add("pulsestream.kafka.topic", () -> TOPIC);
	}

	@Test
	void configuresAllInSyncReplicaAcknowledgements() {
		var producerConfig = kafkaTemplate.getProducerFactory().getConfigurationProperties();
		assertEquals("all", producerConfig.get(ProducerConfig.ACKS_CONFIG));
	}

	@Test
	void publishesTheHttpEventWithItsServiceKeyAndBrokerAppendTime() throws Exception {
		createTopic();
		String payload = """
				{
				  "eventId": "%s",
				  "service": "payments-api",
				  "occurredAt": "2026-01-01T12:00:15Z",
				  "level": "ERROR"
				}
				""".formatted(UUID.randomUUID());
		var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/events"))
			.timeout(TIMEOUT)
			.header("Content-Type", "application/json")
			.POST(HttpRequest.BodyPublishers.ofString(payload))
			.build();

		try (var client = HttpClient.newHttpClient()) {
			assertEquals(202, client.send(request, BodyHandlers.discarding()).statusCode());
		}

		var record = readFromTopic();
		assertEquals("payments-api", record.key());
		assertEquals(jsonMapper.readTree(payload), jsonMapper.readTree(record.value()));
		assertEquals(TimestampType.LOG_APPEND_TIME, record.timestampType());
	}

	private static void createTopic() throws Exception {
		var topic = new NewTopic(TOPIC, 1, (short) 1)
			.configs(Map.of(TopicConfig.MESSAGE_TIMESTAMP_TYPE_CONFIG, "LogAppendTime"));
		try (var admin = Admin
			.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
			admin.createTopics(List.of(topic)).all().get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
		}
	}

	private static ConsumerRecord<String, String> readFromTopic() {
		var settings = Map.<String, Object>of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
		var partition = List.of(new TopicPartition(TOPIC, 0));
		try (var consumer = new KafkaConsumer<String, String>(settings)) {
			consumer.assign(partition);
			consumer.seekToBeginning(partition);
			long deadline = System.nanoTime() + TIMEOUT.toNanos();
			while (System.nanoTime() < deadline) {
				var records = consumer.poll(Duration.ofMillis(250));
				if (!records.isEmpty()) {
					return records.iterator().next();
				}
			}
		}
		throw new AssertionError("No event received from " + TOPIC);
	}

}
