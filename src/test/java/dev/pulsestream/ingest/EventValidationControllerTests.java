package dev.pulsestream.ingest;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;
import tools.jackson.databind.json.JsonMapper;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(EventValidationController.class)
@Import(EventJsonConfiguration.class)
class EventValidationControllerTests {

	private static final Map<String, Object> VALID_EVENT = Map.of(
			"eventId", "7acb8eaa-8649-4c8f-a0d7-6ac526320f95",
			"service", "payments-api",
			"occurredAt", "2026-01-01T12:00:15Z",
			"level", "ERROR");

	@Autowired
	private MockMvc mvc;

	@Autowired
	private JsonMapper jsonMapper;

	@ParameterizedTest
	@ValueSource(strings = {"INFO", "WARN", "ERROR"})
	void acceptsValidEvent(String level) throws Exception {
		var event = new HashMap<>(VALID_EVENT);
		event.put("level", level);
		submit(event).andExpect(status().isNoContent());
	}

	@ParameterizedTest
	@ValueSource(strings = {"eventId", "service", "occurredAt", "level"})
	void rejectsMissingField(String field) throws Exception {
		var event = new HashMap<>(VALID_EVENT);
		event.remove(field);
		submit(event).andExpect(status().isBadRequest());
	}

	@ParameterizedTest
	@CsvSource({
			"eventId, invalid-uuid",
			"service, '   '",
			"occurredAt, yesterday",
			"occurredAt, 2026-01-01T12:00:15",
			"level, 1",
			"level, TRACE"
	})
	void rejectsInvalidField(String field, String value) throws Exception {
		var event = new HashMap<>(VALID_EVENT);
		event.put(field, value);
		submit(event).andExpect(status().isBadRequest());
	}

	@ParameterizedTest
	@ValueSource(strings = {"occurredAt", "level", "service"})
	void rejectsNumericValuesInTextFields(String field) throws Exception {
		var event = new HashMap<>(VALID_EVENT);
		event.put(field, 1);
		submit(event).andExpect(status().isBadRequest());
	}

	@Test
	void rejectsBooleanService() throws Exception {
		var event = new HashMap<>(VALID_EVENT);
		event.put("service", true);
		submit(event).andExpect(status().isBadRequest());
	}

	@Test
	void rejectsMalformedJson() throws Exception {
		mvc.perform(post("/events/validate")
						.contentType(MediaType.APPLICATION_JSON)
						.content("{"))
				.andExpect(status().isBadRequest());
	}

	private ResultActions submit(Map<String, Object> event) throws Exception {
		return mvc.perform(post("/events/validate")
				.contentType(MediaType.APPLICATION_JSON)
				.content(jsonMapper.writeValueAsString(event)));
	}

}
