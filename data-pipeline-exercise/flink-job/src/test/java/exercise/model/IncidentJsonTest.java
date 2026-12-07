package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The JSON a consumer of {@code network-incidents} reads: the fields of
 * ADR-0002's incident contract, in its order, with the resolution only on a
 * resolved record.
 */
class IncidentJsonTest {

    private static final Company NORTHWIND = new Company(
            "C-NORTH",
            "Northwind Clinics",
            "SITE-1001",
            "Chicago site 1001",
            "Chicago",
            "Illinois",
            -5,
            "Managed",
            "Gold");

    private static final String NORTHWIND_JSON = "{"
            + "\"companyId\":\"C-NORTH\","
            + "\"companyName\":\"Northwind Clinics\","
            + "\"siteId\":\"SITE-1001\","
            + "\"siteName\":\"Chicago site 1001\","
            + "\"city\":\"Chicago\","
            + "\"region\":\"Illinois\","
            + "\"utcOffsetHours\":-5,"
            + "\"managementStatus\":\"Managed\","
            + "\"serviceTier\":\"Gold\""
            + "}";

    @Test
    @DisplayName("An opened device outage is written with a null interface and no resolution")
    void openedDeviceIncidentIsWrittenWithoutAResolution() {
        Incident incident = Incident.opened(
                IncidentType.DEVICE_OUTAGE,
                "SIM-1-00001",
                null,
                Instant.parse("2026-09-01T00:00:00Z"),
                Instant.parse("2026-09-01T00:05:00Z"),
                NORTHWIND);

        assertEquals(
                "{"
                        + "\"incidentId\":\"SIM-1-00001:DEVICE_OUTAGE:1788220800\","
                        + "\"event\":\"OPENED\","
                        + "\"type\":\"DEVICE_OUTAGE\","
                        + "\"serialNumber\":\"SIM-1-00001\","
                        + "\"interface\":null,"
                        + "\"startedAt\":\"2026-09-01T00:00:00Z\","
                        + "\"openedAt\":\"2026-09-01T00:05:00Z\","
                        + "\"company\":" + NORTHWIND_JSON
                        + "}",
                IncidentJson.toJson(incident));
    }

    @Test
    @DisplayName("An opened link failure of an edge with no inventory row carries its interface and a null company")
    void openedLinkIncidentCarriesItsInterfaceAndANullCompany() {
        Incident incident = Incident.opened(
                IncidentType.LINK_FAILURE,
                "SIM-1-00010",
                "GE1",
                Instant.parse("2026-12-04T09:52:00Z"),
                Instant.parse("2026-12-04T10:03:00Z"),
                null);

        assertEquals(
                "{"
                        + "\"incidentId\":\"SIM-1-00010|GE1:LINK_FAILURE:1796377920\","
                        + "\"event\":\"OPENED\","
                        + "\"type\":\"LINK_FAILURE\","
                        + "\"serialNumber\":\"SIM-1-00010\","
                        + "\"interface\":\"GE1\","
                        + "\"startedAt\":\"2026-12-04T09:52:00Z\","
                        + "\"openedAt\":\"2026-12-04T10:03:00Z\","
                        + "\"company\":null"
                        + "}",
                IncidentJson.toJson(incident));
    }

    @Test
    @DisplayName("A resolved incident is written with its duration and no opened time")
    void resolvedIncidentIsWrittenWithItsDuration() {
        Incident incident = Incident.resolved(
                IncidentType.DEVICE_OUTAGE,
                "SIM-1-00001",
                null,
                Instant.parse("2026-09-01T00:00:00Z"),
                Instant.parse("2026-09-01T00:08:00Z"),
                NORTHWIND);

        assertEquals(
                "{"
                        + "\"incidentId\":\"SIM-1-00001:DEVICE_OUTAGE:1788220800\","
                        + "\"event\":\"RESOLVED\","
                        + "\"type\":\"DEVICE_OUTAGE\","
                        + "\"serialNumber\":\"SIM-1-00001\","
                        + "\"interface\":null,"
                        + "\"startedAt\":\"2026-09-01T00:00:00Z\","
                        + "\"resolvedAt\":\"2026-09-01T00:08:00Z\","
                        + "\"durationSeconds\":480,"
                        + "\"company\":" + NORTHWIND_JSON
                        + "}",
                IncidentJson.toJson(incident));
    }
}
