package dev.pulsestream.streaming;

import java.io.Serial;
import java.nio.charset.StandardCharsets;
import java.time.Instant;

import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;

public record KafkaEventRecord(String topic, int partition, long offset, String payload, Instant appendedAt) {

	static final class Deserializer implements KafkaRecordDeserializationSchema<KafkaEventRecord> {

		@Serial
		private static final long serialVersionUID = 1L;

		@Override
		public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<KafkaEventRecord> output) {
			byte[] value = record.value();
			String payload = value == null ? null : new String(value, StandardCharsets.UTF_8);
			Instant appendedAt = null;
			if (record.timestampType() == TimestampType.LOG_APPEND_TIME && record.timestamp() >= 0) {
				appendedAt = Instant.ofEpochMilli(record.timestamp());
			}
			output.collect(
					new KafkaEventRecord(record.topic(), record.partition(), record.offset(), payload, appendedAt));
		}

		@Override
		public TypeInformation<KafkaEventRecord> getProducedType() {
			return TypeInformation.of(KafkaEventRecord.class);
		}

	}

}
