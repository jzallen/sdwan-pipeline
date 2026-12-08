package exercise.incidents;

import exercise.incidents.adapters.flink.ChecksFromRecords;
import exercise.incidents.adapters.flink.FlinkTypes;
import exercise.incidents.adapters.flink.IncidentHoldFunction;
import exercise.incidents.adapters.flink.ReadingTimeWatermarks;
import exercise.incidents.adapters.kafka.NetworkEventsSource;
import exercise.incidents.adapters.kafka.NetworkIncidentsSink;
import exercise.incidents.domain.Check;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Wires the job: {@code network-events} records become device and link checks,
 * each key is judged by the incident hold rule, and only incidents reach
 * {@code network-incidents}. The business logic lives in
 * {@code exercise.incidents.domain}; this class only connects the adapters.
 *
 * <p>The holds run on event time: each check's time is its reading's
 * {@code observedAt}, and the watermark moves after every check (see
 * {@link ReadingTimeWatermarks}). Replaying the topic from the earliest offset
 * therefore gives the same incidents as the live run (ADR-0003).
 */
public final class NetworkIncidentsJob {

    private NetworkIncidentsJob() {
    }

    public static void main(String[] args) throws Exception {
        Settings settings = Settings.fromEnv();

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        env.getConfig().disableGenericTypes();

        env.fromSource(NetworkEventsSource.of(settings), WatermarkStrategy.noWatermarks(), "network-events")
                .flatMap(new ChecksFromRecords())
                .name("checks")
                .returns(FlinkTypes.CHECK)
                .assignTimestampsAndWatermarks(ReadingTimeWatermarks.strategy())
                .name("reading-time")
                .keyBy(Check::key, Types.STRING)
                .process(new IncidentHoldFunction())
                .name("incident-holds")
                .returns(FlinkTypes.INCIDENT)
                .sinkTo(NetworkIncidentsSink.of(settings))
                .name("network-incidents");

        env.execute("network-incidents");
    }
}
