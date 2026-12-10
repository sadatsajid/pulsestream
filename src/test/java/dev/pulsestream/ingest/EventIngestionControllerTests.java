package dev.pulsestream.ingest;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventIngestionController.class)
@Import(EventJsonConfiguration.class)
class EventIngestionControllerTests {

	private static final String TOPIC = "pulsestream.events.v1";

	private static final String SERVICE = "payments-api";

	private static final String VALID_EVENT = """
			{
			  "eventId": "7acb8eaa-8649-4c8f-a0d7-6ac526320f95",
			  "service": "payments-api",
			  "occurredAt": "2026-01-01T12:00:15Z",
			  "level": "ERROR"
			}
			""";

	@Autowired
	private MockMvc mvc;

	@Autowired
	private JsonMapper jsonMapper;

	@MockitoBean
	private KafkaTemplate<String, String> kafkaTemplate;

	@Test
	void waitsForBrokerAcknowledgementBeforeAccepting() throws Exception {
		var acknowledgement = new CompletableFuture<SendResult<String, String>>();
		when(kafkaTemplate.send(eq(TOPIC), eq(SERVICE), anyString())).thenReturn(acknowledgement);

		var pending = mvc.perform(post("/events")
						.contentType(MediaType.APPLICATION_JSON)
						.content(VALID_EVENT))
				.andExpect(request().asyncStarted())
				.andReturn();

		var published = ArgumentCaptor.forClass(String.class);
		verify(kafkaTemplate).send(eq(TOPIC), eq(SERVICE), published.capture());
		assertEquals(jsonMapper.readTree(VALID_EVENT), jsonMapper.readTree(published.getValue()));
		assertThrows(IllegalStateException.class, () -> pending.getAsyncResult(0));

		acknowledgement.complete(mock());
		mvc.perform(asyncDispatch(pending)).andExpect(status().isAccepted());
	}

	@Test
	void returnsServiceUnavailableWhenKafkaFailsTheSend() throws Exception {
		var acknowledgement = new CompletableFuture<SendResult<String, String>>();
		when(kafkaTemplate.send(eq(TOPIC), eq(SERVICE), anyString())).thenReturn(acknowledgement);

		var pending = mvc.perform(post("/events")
						.contentType(MediaType.APPLICATION_JSON)
						.content(VALID_EVENT))
				.andExpect(request().asyncStarted())
				.andReturn();

		acknowledgement.completeExceptionally(new KafkaException("Send failed"));
		mvc.perform(asyncDispatch(pending)).andExpect(status().isServiceUnavailable());
	}

	@Test
	void returnsServiceUnavailableWhenKafkaCannotStartTheSend() throws Exception {
		when(kafkaTemplate.send(eq(TOPIC), eq(SERVICE), anyString()))
				.thenThrow(new KafkaException("Producer could not start the send"));

		var response = mvc.perform(post("/events")
						.contentType(MediaType.APPLICATION_JSON)
						.content(VALID_EVENT))
				.andExpect(request().asyncStarted())
				.andReturn();

		mvc.perform(asyncDispatch(response)).andExpect(status().isServiceUnavailable());
	}

	@Test
	void rejectsInvalidEventBeforeCallingKafka() throws Exception {
		mvc.perform(post("/events")
						.contentType(MediaType.APPLICATION_JSON)
						.content(VALID_EVENT.replace("\"ERROR\"", "2")))
				.andExpect(status().isBadRequest());

		verifyNoInteractions(kafkaTemplate);
	}

}
