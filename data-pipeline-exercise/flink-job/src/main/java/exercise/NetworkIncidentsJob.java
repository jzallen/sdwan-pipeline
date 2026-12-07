package exercise;

import exercise.incident.Check;
import exercise.incident.IncidentHoldFunction;
import exercise.incident.NetworkEventChecks;
import exercise.model.Incident;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Reads {@code network-events}, judges every device and link against the
 * incident hold rules, and writes each incident to {@code network-incidents}.
 * Only incidents reach the sink.
 *
 * <p>The holds run on processing time, so no watermark is needed; replaying the
 * topic from the earliest offset therefore judges the backlog against the
 * clock of the run.
 */
public class NetworkIncidentsJob {
    public static void main(String[] args) throws Exception {
        String bootstrap = getenv("KAFKA_BOOTSTRAP", "kafka:9093");
        String sourceTopic = getenv("NETWORK_EVENTS_TOPIC", "network-events");
        String sinkTopic = getenv("NETWORK_INCIDENTS_TOPIC", "network-incidents");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);
        // A record or a hold that Flink cannot describe would silently fall
        // back to Kryo, which cannot serialize Java records. Fail instead.
        env.getConfig().disableGenericTypes();

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(sourceTopic)
                .setGroupId("network-incidents")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        KafkaSink<Incident> sink = KafkaSink.<Incident>builder()
                .setBootstrapServers(bootstrap)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new IncidentRecordSchema(sinkTopic))
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "network-events")
                .flatMap(new NetworkEventChecks())
                .name("checks")
                .returns(TypeInformation.of(Check.class))
                .keyBy(Check::key, Types.STRING)
                .process(new IncidentHoldFunction())
                .name("incident-holds")
                .returns(TypeInformation.of(Incident.class))
                .sinkTo(sink)
                .name("network-incidents");

        env.execute("network-incidents");
    }

    private static String getenv(String name, String fallback) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            return fallback;
        }
        return value;
    }
}
