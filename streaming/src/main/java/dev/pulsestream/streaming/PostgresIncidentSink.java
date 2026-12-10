package dev.pulsestream.streaming;

import java.io.IOException;
import java.io.Serial;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.Map;

import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.MetricGroup;
import org.postgresql.ds.PGSimpleDataSource;

final class PostgresIncidentSink implements Sink<ServiceIncident> {

	@Serial
	private static final long serialVersionUID = 1L;

	private static final String INSERT = """
			INSERT INTO incidents (service, window_start, window_end, error_count)
			VALUES (?, ?, ?, ?)
			ON CONFLICT (service, window_start) DO NOTHING
			""";

	private final String jdbcUrl;

	private final String username;

	private final String password;

	PostgresIncidentSink(String jdbcUrl, String username, String password) {
		this.jdbcUrl = jdbcUrl;
		this.username = username;
		this.password = password;
	}

	static PostgresIncidentSink fromSettings(Map<String, String> settings, String defaultUrl) {
		return new PostgresIncidentSink(settings.getOrDefault("PULSESTREAM_DB_URL", defaultUrl),
				settings.getOrDefault("PULSESTREAM_DB_USER", "pulsestream"),
				settings.getOrDefault("PULSESTREAM_DB_PASSWORD", "pulsestream"));
	}

	@Override
	public SinkWriter<ServiceIncident> createWriter(WriterInitContext context) throws IOException {
		var dataSource = new PGSimpleDataSource();
		dataSource.setURL(jdbcUrl);
		dataSource.setUser(username);
		dataSource.setPassword(password);
		dataSource.setConnectTimeout(5);
		dataSource.setSocketTimeout(10);
		var metrics = context.metricGroup().addGroup("postgres_incidents");
		try {
			return new IncidentWriter(dataSource.getConnection(), metrics);
		}
		catch (SQLException failure) {
			throw new IOException("Could not open the PostgreSQL incident writer", failure);
		}
	}

	private static final class IncidentWriter implements SinkWriter<ServiceIncident> {

		private final Connection connection;

		private final PreparedStatement insert;

		private final Counter inserted;

		private final Counter conflicts;

		private final Counter writeFailures;

		IncidentWriter(Connection connection, MetricGroup metrics) throws SQLException {
			this.connection = connection;
			try {
				connection.setAutoCommit(true);
				this.insert = connection.prepareStatement(INSERT);
			}
			catch (SQLException failure) {
				try {
					connection.close();
				}
				catch (SQLException closeFailure) {
					failure.addSuppressed(closeFailure);
				}
				throw failure;
			}
			this.inserted = metrics.counter("inserted");
			this.conflicts = metrics.counter("conflicts");
			this.writeFailures = metrics.counter("writeFailures");
		}

		@Override
		public void write(ServiceIncident incident, Context context) throws IOException {
			try {
				insert.setString(1, incident.service());
				insert.setObject(2, incident.windowStart().atOffset(ZoneOffset.UTC));
				insert.setObject(3, incident.windowEnd().atOffset(ZoneOffset.UTC));
				insert.setLong(4, incident.errorCount());
				if (insert.executeUpdate() == 0) {
					conflicts.inc();
				}
				else {
					inserted.inc();
				}
			}
			catch (SQLException failure) {
				writeFailures.inc();
				throw new IOException("Could not persist incident in PostgreSQL", failure);
			}
		}

		@Override
		public void flush(boolean endOfInput) {
			// Each insert commits synchronously, so the writer has no buffered rows.
		}

		@Override
		public void close() throws SQLException {
			try (connection; insert) {
				// Close the prepared statement before its connection.
			}
		}

	}

}
