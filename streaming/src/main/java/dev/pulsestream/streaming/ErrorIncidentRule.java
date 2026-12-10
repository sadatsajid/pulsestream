package dev.pulsestream.streaming;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;

final class ErrorIncidentRule {

	private static final long MINIMUM_ERRORS = 5;

	private ErrorIncidentRule() {
	}

	static SingleOutputStreamOperator<ServiceIncident> detect(DataStream<ErrorWindowCount> windowCounts) {
		return windowCounts
				.filter(window -> window.count() >= MINIMUM_ERRORS)
				.map(window -> new ServiceIncident(
						window.service(), window.windowStart(), window.windowEnd(), window.count()));
	}

}
