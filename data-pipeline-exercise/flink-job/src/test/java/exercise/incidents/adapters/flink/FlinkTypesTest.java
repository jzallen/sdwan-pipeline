package exercise.incidents.adapters.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Check.Health;
import exercise.incidents.domain.Incident;
import exercise.incidents.domain.IncidentType;
import java.time.Instant;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class FlinkTypesTest {

    private static <T> T roundTrip(TypeInformation<T> type, T value) throws Exception {
        ExecutionConfig config = new ExecutionConfig();
        config.disableGenericTypes();
        TypeSerializer<T> serializer = type.createSerializer(config.getSerializerConfig());
        DataOutputSerializer out = new DataOutputSerializer(256);
        serializer.serialize(value, out);
        return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
    }

    @Test
    @DisplayName("An incident survives Flink's serializer")
    void incidentSerializer_ResolvedIncident_RoundTripsUnchanged() throws Exception {
        Incident incident = Incident.resolved(
                IncidentType.LINK_FAILURE, "EDGE-1", "GE1",
                Instant.parse("2026-12-07T10:00:00Z"), Instant.parse("2026-12-07T10:15:00Z"),
                "{\"companyId\":\"C-NORTH\"}");

        assertEquals(incident, roundTrip(FlinkTypes.INCIDENT, incident));
    }

    @Test
    @DisplayName("A link check survives Flink's serializer")
    void checkSerializer_LinkCheckWithCompany_RoundTripsUnchanged() throws Exception {
        Check check = new Check(
                "EDGE-1", "GE1", Health.DOWN, Instant.parse("2026-12-07T10:00:00Z"), "{\"companyId\":\"C-NORTH\"}");

        assertEquals(check, roundTrip(FlinkTypes.CHECK, check));
    }

    @Test
    @DisplayName("A stored key state with an open hold survives Flink's serializer")
    void storedKeyStateSerializer_OpenHold_RoundTripsUnchanged() throws Exception {
        StoredKeyState state = new StoredKeyState(
                new Check("EDGE-1", null, Health.DOWN, Instant.parse("2026-12-07T10:00:00Z"), null), true,
                Instant.parse("2026-12-07T10:06:00Z"));

        assertEquals(state, roundTrip(FlinkTypes.STORED_KEY_STATE, state));
    }

    @Test
    @DisplayName("A stored key state for a healthy key survives Flink's serializer")
    void storedKeyStateSerializer_HealthyKey_RoundTripsUnchanged() throws Exception {
        StoredKeyState state = new StoredKeyState(null, false, Instant.parse("2026-12-07T10:06:00Z"));

        assertEquals(state, roundTrip(FlinkTypes.STORED_KEY_STATE, state));
    }
}
