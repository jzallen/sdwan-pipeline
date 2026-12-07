package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Readings and incidents survive the serializers Flink picks for them, which
 * is what keyed state and a {@code keyBy} use.
 */
class FlinkStateSerializationTest {

    private static final Company NORTHWIND = new Company(
            "C-NORTH",
            "Northwind Clinics",
            "SITE-1001",
            "Chicago site 1001",
            "Chicago",
            "Illinois",
            -5,
            "Managed - Priority",
            "Gold");

    @Test
    @DisplayName("A reading with links comes back unchanged from Flink's serializer")
    void readingWithLinksSurvivesFlinkSerialization() throws IOException {
        Reading reading = new Reading(
                1,
                "SIM-1-00016",
                "host_1",
                Instant.parse("2026-09-01T00:10:00Z"),
                EdgeState.CONNECTED,
                Instant.parse("2026-08-30T12:00:00Z"),
                DeviceStatus.HEALTHY,
                List.of(
                        new Link(
                                "GE1",
                                LinkState.DISCONNECTED,
                                Instant.parse("2026-09-01T00:00:00Z"),
                                LinkStatus.FAILED,
                                "CKT-SIM-1-00016-GE1",
                                "Metro Fiber"),
                        new Link("GE2", LinkState.STABLE, null, LinkStatus.HEALTHY, null, null)),
                true,
                NORTHWIND,
                "11111111-1111-4111-8111-111111111111");

        assertEquals(reading, roundTrip(reading, Reading.class));
    }

    @Test
    @DisplayName("A never-activated reading with no links or company comes back unchanged")
    void readingWithoutLinksSurvivesFlinkSerialization() throws IOException {
        Reading reading = new Reading(
                1,
                "SIM-1-00020",
                "host_1",
                Instant.parse("2026-09-01T00:10:00Z"),
                EdgeState.NEVER_ACTIVATED,
                null,
                DeviceStatus.NOT_MONITORED,
                List.of(),
                false,
                null,
                "11111111-1111-4111-8111-111111111111");

        assertEquals(reading, roundTrip(reading, Reading.class));
    }

    @Test
    @DisplayName("A resolved incident comes back unchanged from Flink's serializer")
    void incidentSurvivesFlinkSerialization() throws IOException {
        Incident incident = Incident.resolved(
                IncidentType.LINK_FAILURE,
                "SIM-1-00010",
                "GE1",
                Instant.parse("2026-12-04T09:52:00Z"),
                Instant.parse("2026-12-04T10:06:00Z"),
                NORTHWIND);

        assertEquals(incident, roundTrip(incident, Incident.class));
    }

    private static <T> T roundTrip(T value, Class<T> type) throws IOException {
        TypeSerializer<T> serializer =
                TypeInformation.of(type).createSerializer(new ExecutionConfig());
        DataOutputSerializer out = new DataOutputSerializer(256);
        serializer.serialize(value, out);
        return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
    }
}
