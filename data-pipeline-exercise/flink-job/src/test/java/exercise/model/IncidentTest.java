package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The incidents ADR-0002's state machine publishes: how each one names itself,
 * how long a resolved one lasted, and which incidents the contract refuses.
 */
class IncidentTest {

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

    private static final Instant DEVICE_DOWN_SINCE = Instant.parse("2026-09-01T00:00:00Z");
    private static final Instant LINK_DOWN_SINCE = Instant.parse("2026-12-04T09:52:00Z");

    @Test
    @DisplayName("A device outage names itself by serial number, and carries no interface")
    void deviceIncidentIsNamedByItsSerialNumberAlone() {
        Incident incident = Incident.opened(
                IncidentType.DEVICE_OUTAGE,
                "SIM-1-00001",
                null,
                DEVICE_DOWN_SINCE,
                Instant.parse("2026-09-01T00:05:00Z"),
                NORTHWIND);

        assertEquals(
                new Incident(
                        "SIM-1-00001:DEVICE_OUTAGE:1788220800",
                        IncidentEvent.OPENED,
                        IncidentType.DEVICE_OUTAGE,
                        "SIM-1-00001",
                        null,
                        DEVICE_DOWN_SINCE,
                        Instant.parse("2026-09-01T00:05:00Z"),
                        null,
                        null,
                        NORTHWIND),
                incident);
    }

    @Test
    @DisplayName("A link failure names itself by serial number and interface")
    void linkIncidentIsNamedByItsSerialNumberAndInterface() {
        Incident incident = Incident.opened(
                IncidentType.LINK_FAILURE,
                "SIM-1-00010",
                "GE1",
                LINK_DOWN_SINCE,
                Instant.parse("2026-12-04T10:03:00Z"),
                NORTHWIND);

        assertEquals(
                new Incident(
                        "SIM-1-00010|GE1:LINK_FAILURE:1796377920",
                        IncidentEvent.OPENED,
                        IncidentType.LINK_FAILURE,
                        "SIM-1-00010",
                        "GE1",
                        LINK_DOWN_SINCE,
                        Instant.parse("2026-12-04T10:03:00Z"),
                        null,
                        null,
                        NORTHWIND),
                incident);
    }

    @Test
    @DisplayName("A resolved incident carries how many seconds it lasted, and no opened time")
    void resolvedIncidentMeasuresWhatItLasted() {
        Incident incident = Incident.resolved(
                IncidentType.DEVICE_OUTAGE,
                "SIM-1-00001",
                null,
                DEVICE_DOWN_SINCE,
                Instant.parse("2026-09-01T00:08:00Z"),
                NORTHWIND);

        assertEquals(
                new Incident(
                        "SIM-1-00001:DEVICE_OUTAGE:1788220800",
                        IncidentEvent.RESOLVED,
                        IncidentType.DEVICE_OUTAGE,
                        "SIM-1-00001",
                        null,
                        DEVICE_DOWN_SINCE,
                        null,
                        Instant.parse("2026-09-01T00:08:00Z"),
                        480L,
                        NORTHWIND),
                incident);
    }

    @Test
    @DisplayName("The same outage seen again, and opened by a later reading, keeps its id")
    void theSameOutageOpenedTwiceKeepsOneId() {
        Incident firstRun = Incident.opened(
                IncidentType.LINK_FAILURE,
                "SIM-1-00010",
                "GE1",
                LINK_DOWN_SINCE,
                Instant.parse("2026-12-04T10:03:00Z"),
                NORTHWIND);
        Incident afterReplay = Incident.opened(
                IncidentType.LINK_FAILURE,
                "SIM-1-00010",
                "GE1",
                LINK_DOWN_SINCE,
                Instant.parse("2026-12-04T10:06:00Z"),
                null);

        assertEquals(
                List.of(
                        "SIM-1-00010|GE1:LINK_FAILURE:1796377920",
                        "SIM-1-00010|GE1:LINK_FAILURE:1796377920"),
                List.of(firstRun.incidentId(), afterReplay.incidentId()));
    }

    @Test
    @DisplayName("A device outage that names an interface is refused")
    void deviceIncidentWithAnInterfaceIsRefused() {
        IllegalArgumentException refused = assertThrows(
                IllegalArgumentException.class,
                () -> Incident.opened(
                        IncidentType.DEVICE_OUTAGE,
                        "SIM-1-00001",
                        "GE1",
                        DEVICE_DOWN_SINCE,
                        Instant.parse("2026-09-01T00:05:00Z"),
                        NORTHWIND));

        assertTrue(refused.getMessage().contains("DEVICE_OUTAGE"), refused.getMessage());
        assertTrue(refused.getMessage().contains("GE1"), refused.getMessage());
    }

    @Test
    @DisplayName("A link failure that names no interface is refused")
    void linkIncidentWithoutAnInterfaceIsRefused() {
        IllegalArgumentException refused = assertThrows(
                IllegalArgumentException.class,
                () -> Incident.opened(
                        IncidentType.LINK_FAILURE,
                        "SIM-1-00010",
                        null,
                        LINK_DOWN_SINCE,
                        Instant.parse("2026-12-04T10:03:00Z"),
                        NORTHWIND));

        assertTrue(refused.getMessage().contains("LINK_FAILURE"), refused.getMessage());
        assertTrue(
                refused.getMessage().contains("serialNumber|interface"),
                refused.getMessage());
    }

    @Test
    @DisplayName("An incident built with an id of its own is refused")
    void anIncidentCarryingAnIdItDoesNotDeriveIsRefused() {
        IllegalArgumentException refused = assertThrows(
                IllegalArgumentException.class,
                () -> new Incident(
                        "SIM-1-00001:DEVICE_OUTAGE:0",
                        IncidentEvent.OPENED,
                        IncidentType.DEVICE_OUTAGE,
                        "SIM-1-00001",
                        null,
                        DEVICE_DOWN_SINCE,
                        Instant.parse("2026-09-01T00:05:00Z"),
                        null,
                        null,
                        NORTHWIND));

        assertTrue(
                refused.getMessage().contains("SIM-1-00001:DEVICE_OUTAGE:1788220800"),
                refused.getMessage());
    }
}
