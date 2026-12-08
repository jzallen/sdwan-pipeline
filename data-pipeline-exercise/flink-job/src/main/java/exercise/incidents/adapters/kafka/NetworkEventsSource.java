package exercise.incidents.adapters.kafka;

import exercise.incidents.Settings;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;

/** Reads {@code network-events} record bodies as text, from the earliest offset. */
public final class NetworkEventsSource {

    static final String GROUP_ID = "network-incidents";

    private NetworkEventsSource() {
    }

    public static KafkaSource<String> of(Settings settings) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(settings.kafkaBootstrap())
                .setTopics(settings.networkEventsTopic())
                .setGroupId(GROUP_ID)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }
}
