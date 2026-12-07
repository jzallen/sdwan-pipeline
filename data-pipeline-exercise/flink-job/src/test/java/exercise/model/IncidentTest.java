package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class IncidentTest {

    private static final String COMPANY =
            "{\"companyId\":\"C-NORTH\",\"managementStatus\":\"Managed - Priority\"}";

    @Test
    void deviceIncidentHasNoInterfaceAndIsNamedBySerial() {
        Incident incident = Incident.opened(
                IncidentType.DEVICE_OUTAGE, "SIM-1-00001", null,
                Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-01T00:06:00Z"), COMPANY);

        assertEquals("""
                {"incidentId":"SIM-1-00001:DEVICE_OUTAGE:1788220800","event":"OPENED",\
                "type":"DEVICE_OUTAGE","serialNumber":"SIM-1-00001","interface":null,\
                "startedAt":"2026-09-01T00:00:00Z","openedAt":"2026-09-01T00:06:00Z",\
                "company":{"companyId":"C-NORTH","managementStatus":"Managed - Priority"}}""",
                incident.toJson());
    }

    @Test
    void linkIncidentIsNamedBySerialAndInterface() {
        Incident incident = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1",
                Instant.parse("2026-12-04T09:52:00Z"), Instant.parse("2026-12-04T10:03:00Z"), null);

        assertEquals("""
                {"incidentId":"SIM-1-00010|GE1:LINK_FAILURE:1796377920","event":"OPENED",\
                "type":"LINK_FAILURE","serialNumber":"SIM-1-00010","interface":"GE1",\
                "startedAt":"2026-12-04T09:52:00Z","openedAt":"2026-12-04T10:03:00Z","company":null}""",
                incident.toJson());
    }

    @Test
    void resolvedIncidentLastsFromStartToResolution() {
        Incident incident = Incident.resolved(
                IncidentType.DEVICE_OUTAGE, "SIM-1-00001", null,
                Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-01T00:08:00Z"), COMPANY);

        assertEquals("""
                {"incidentId":"SIM-1-00001:DEVICE_OUTAGE:1788220800","event":"RESOLVED",\
                "type":"DEVICE_OUTAGE","serialNumber":"SIM-1-00001","interface":null,\
                "startedAt":"2026-09-01T00:00:00Z","resolvedAt":"2026-09-01T00:08:00Z",\
                "durationSeconds":480,\
                "company":{"companyId":"C-NORTH","managementStatus":"Managed - Priority"}}""",
                incident.toJson());
    }

    @Test
    void sameIncidentBuiltTwiceHasTheSameId() {
        Instant start = Instant.parse("2026-12-04T09:52:00Z");
        Incident first = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1", start, Instant.parse("2026-12-04T10:03:00Z"), COMPANY);
        Incident replayed = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1", start, Instant.parse("2026-12-04T10:06:00Z"), null);

        assertEquals(
                List.of("SIM-1-00010|GE1:LINK_FAILURE:1796377920", "SIM-1-00010|GE1:LINK_FAILURE:1796377920"),
                List.of(first.incidentId(), replayed.incidentId()));
    }
}
