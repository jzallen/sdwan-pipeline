package exercise.incidents.adapters.kafka;

import exercise.incidents.adapters.json.IncidentEncoder;
import exercise.incidents.domain.Incident;
import java.nio.charset.StandardCharsets;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * How an incident reaches {@code network-incidents}: its JSON body as the
 * value, keyed by the serial number so every record of one device lands on the
 * same partition and stays in order.
 */
final class IncidentRecordSchema implements KafkaRecordSerializationSchema<Incident> {

    private final String topic;

    IncidentRecordSchema(String topic) {
        this.topic = topic;
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(
            Incident incident, KafkaSinkContext context, Long timestamp) {
        return new ProducerRecord<>(
                topic,
                incident.serialNumber().getBytes(StandardCharsets.UTF_8),
                IncidentEncoder.encode(incident).getBytes(StandardCharsets.UTF_8));
    }
}
