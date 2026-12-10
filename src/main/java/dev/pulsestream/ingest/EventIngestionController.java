package dev.pulsestream.ingest;

import java.util.concurrent.CompletableFuture;

import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

@RestController
class EventIngestionController {

	private static final Logger logger = LoggerFactory.getLogger(EventIngestionController.class);

	private final KafkaTemplate<String, String> kafkaTemplate;

	private final JsonMapper jsonMapper;

	private final String topic;

	EventIngestionController(KafkaTemplate<String, String> kafkaTemplate, JsonMapper jsonMapper,
			@Value("${pulsestream.kafka.topic}") String topic) {
		this.kafkaTemplate = kafkaTemplate;
		this.jsonMapper = jsonMapper;
		this.topic = topic;
	}

	@PostMapping(path = "/events", consumes = MediaType.APPLICATION_JSON_VALUE)
	CompletableFuture<ResponseEntity<Void>> ingest(@Valid @RequestBody EventPayload event) {
		String payload = jsonMapper.writeValueAsString(event);
		try {
			return kafkaTemplate.send(topic, event.service(), payload)
					.handle((result, failure) -> failure == null
							? ResponseEntity.accepted().build()
							: unavailable(event, failure));
		}
		catch (KafkaException | org.apache.kafka.common.KafkaException failure) {
			return CompletableFuture.completedFuture(unavailable(event, failure));
		}
	}

	private ResponseEntity<Void> unavailable(EventPayload event, Throwable failure) {
		logger.warn("Could not confirm Kafka delivery for event {}", event.eventId(), failure);
		return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).build();
	}

}
