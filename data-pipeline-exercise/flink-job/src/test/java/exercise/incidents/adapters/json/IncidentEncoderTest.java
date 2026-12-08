package exercise.incidents.adapters.json;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Incident;
import exercise.incidents.domain.IncidentType;
import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class IncidentEncoderTest {

    private static final String COMPANY =
            "{\"companyId\":\"C-NORTH\",\"managementStatus\":\"Managed - Priority\"}";

    @Test
    @DisplayName("A device incident has no interface and is named by serial")
    void encode_OpenedDeviceOutage_WritesNullInterfaceAndSerialId() {
        Incident incident = Incident.opened(
                IncidentType.DEVICE_OUTAGE, "SIM-1-00001", null,
                Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-01T00:06:00Z"), COMPANY);

        assertEquals("""
                {"incidentId":"SIM-1-00001:DEVICE_OUTAGE:1788220800","event":"OPENED",\
                "type":"DEVICE_OUTAGE","serialNumber":"SIM-1-00001","interface":null,\
                "startedAt":"2026-09-01T00:00:00Z","openedAt":"2026-09-01T00:06:00Z",\
                "company":{"companyId":"C-NORTH","managementStatus":"Managed - Priority"}}""",
                IncidentEncoder.encode(incident));
    }

    @Test
    @DisplayName("A link incident is named by serial and interface")
    void encode_OpenedLinkFailure_WritesInterfaceAndNullCompany() {
        Incident incident = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1",
                Instant.parse("2026-12-04T09:52:00Z"), Instant.parse("2026-12-04T10:03:00Z"), null);

        assertEquals("""
                {"incidentId":"SIM-1-00010|GE1:LINK_FAILURE:1796377920","event":"OPENED",\
                "type":"LINK_FAILURE","serialNumber":"SIM-1-00010","interface":"GE1",\
                "startedAt":"2026-12-04T09:52:00Z","openedAt":"2026-12-04T10:03:00Z","company":null}""",
                IncidentEncoder.encode(incident));
    }

    @Test
    @DisplayName("A resolved incident lasts from start to resolution")
    void encode_ResolvedIncident_WritesResolvedAtAndDuration() {
        Incident incident = Incident.resolved(
                IncidentType.DEVICE_OUTAGE, "SIM-1-00001", null,
                Instant.parse("2026-09-01T00:00:00Z"), Instant.parse("2026-09-01T00:08:00Z"), COMPANY);

        assertEquals("""
                {"incidentId":"SIM-1-00001:DEVICE_OUTAGE:1788220800","event":"RESOLVED",\
                "type":"DEVICE_OUTAGE","serialNumber":"SIM-1-00001","interface":null,\
                "startedAt":"2026-09-01T00:00:00Z","resolvedAt":"2026-09-01T00:08:00Z",\
                "durationSeconds":480,\
                "company":{"companyId":"C-NORTH","managementStatus":"Managed - Priority"}}""",
                IncidentEncoder.encode(incident));
    }
}
