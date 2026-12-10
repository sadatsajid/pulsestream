package dev.pulsestream.streaming;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Set;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Timeout(30)
class ErrorIncidentRuleTests {

	@Test
	void emitsOneIncidentForEachServiceMinuteWithAtLeastFiveErrors() throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		var first = Instant.parse("2026-01-01T12:00:00Z");
		var second = first.plusSeconds(60);
		var third = second.plusSeconds(60);
		var counts = environment.fromData(
				new ErrorWindowCount("payments-api", first, second, 4),
				new ErrorWindowCount("inventory-api", first, second, 5),
				new ErrorWindowCount("payments-api", second, third, 5),
				new ErrorWindowCount("inventory-api", second, third, 6));

		var actual = new ArrayList<ServiceIncident>();
		try (var results = ErrorIncidentRule.detect(counts).executeAndCollect()) {
			results.forEachRemaining(actual::add);
		}

		assertEquals(3, actual.size());
		assertEquals(Set.of(
				new ServiceIncident("inventory-api", first, second, 5),
				new ServiceIncident("payments-api", second, third, 5),
				new ServiceIncident("inventory-api", second, third, 6)), Set.copyOf(actual));
	}

}
