package dev.pulsestream.streaming;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class KafkaEventRecordTests {

	@Test
	void retainsTheKafkaLocationAlongsideThePayloadAndAppendTime() {
		var appendedAt = Instant.parse("2026-01-01T12:00:00Z");
		byte[] payload = "{".getBytes(StandardCharsets.UTF_8);
		var record = new ConsumerRecord<byte[], byte[]>("pulsestream.decode-test", 2, 73L, appendedAt.toEpochMilli(),
				TimestampType.LOG_APPEND_TIME, ConsumerRecord.NULL_SIZE, payload.length, null, payload,
				new RecordHeaders(), Optional.empty());
		var decoded = new ArrayList<KafkaEventRecord>();

		new KafkaEventRecord.Deserializer().deserialize(record, new ListCollector<>(decoded));

		assertEquals(List.of(new KafkaEventRecord("pulsestream.decode-test", 2, 73L, "{", appendedAt)), decoded);
	}

}
