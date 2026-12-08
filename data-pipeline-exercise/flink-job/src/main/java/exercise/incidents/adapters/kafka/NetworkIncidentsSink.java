package exercise.incidents.adapters.kafka;

import exercise.incidents.Settings;
import exercise.incidents.domain.Incident;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;

/** Writes incidents to {@code network-incidents}, at least once. */
public final class NetworkIncidentsSink {

    private NetworkIncidentsSink() {
    }

    public static KafkaSink<Incident> of(Settings settings) {
        return KafkaSink.<Incident>builder()
                .setBootstrapServers(settings.kafkaBootstrap())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(new IncidentRecordSchema(settings.networkIncidentsTopic()))
                .build();
    }
}
