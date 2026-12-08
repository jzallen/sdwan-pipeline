package exercise.incidents.adapters.kafka;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Incident;
import exercise.incidents.domain.IncidentType;
import java.time.Instant;
import java.util.List;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class IncidentRecordSchemaTest {

    @Test
    @DisplayName("An incident is sent to the topic keyed by serial number with its JSON body")
    void serialize_Incident_KeysBySerialNumberWithJsonValue() {
        Incident incident = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1",
                Instant.parse("2026-12-04T09:52:00Z"), Instant.parse("2026-12-04T10:03:00Z"),
                "{\"companyId\":\"C-NORTH\"}");

        ProducerRecord<byte[], byte[]> record =
                new IncidentRecordSchema("network-incidents").serialize(incident, null, null);

        assertEquals(
                List.of(
                        "network-incidents",
                        "SIM-1-00010",
                        """
                        {"incidentId":"SIM-1-00010|GE1:LINK_FAILURE:1796377920","event":"OPENED",\
                        "type":"LINK_FAILURE","serialNumber":"SIM-1-00010","interface":"GE1",\
                        "startedAt":"2026-12-04T09:52:00Z","openedAt":"2026-12-04T10:03:00Z",\
                        "company":{"companyId":"C-NORTH"}}"""),
                List.of(record.topic(), new String(record.key(), UTF_8), new String(record.value(), UTF_8)));
    }
}
