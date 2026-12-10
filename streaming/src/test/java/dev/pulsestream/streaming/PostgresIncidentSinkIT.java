package dev.pulsestream.streaming;

import java.sql.DriverManager;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Testcontainers
@Timeout(45)
class PostgresIncidentSinkIT {

	@Container
	static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:18.7-alpine")
		.withInitScript("db/001-create-incidents.sql");

	@Test
	void replayKeepsOneRowPerServiceAndWindow() throws Exception {
		var first = Instant.parse("2026-01-01T12:00:00Z");
		var second = first.plusSeconds(60);
		var third = second.plusSeconds(60);
		var payments = new ServiceIncident("payments-api", first, second, 5);
		var nextMinute = new ServiceIncident("payments-api", second, third, 7);
		var otherService = new ServiceIncident("inventory-api", first, second, 6);
		var expected = List.of(otherService, payments, nextMinute);

		write(payments, nextMinute, otherService);
		assertEquals(expected, storedIncidents());

		var changedReplay = new ServiceIncident("payments-api", first, second, 9);
		write(payments, nextMinute, otherService, changedReplay);
		assertEquals(expected, storedIncidents());
	}

	private static void write(ServiceIncident... incidents) throws Exception {
		var environment = StreamExecutionEnvironment.createLocalEnvironment(1);
		environment.fromData(incidents)
			.sinkTo(new PostgresIncidentSink(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword()));
		environment.execute("Write PulseStream test incidents");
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

}
