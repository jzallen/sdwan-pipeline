package exercise.incidents.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check.Health;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class CheckTest {

    private static final Instant AT = Instant.parse("2026-12-07T10:00:00Z");
    private static final String COMPANY = "{\"companyId\":\"C-NORTH\"}";

    private static Reading reading(EdgeState edge, DeviceStatus status, Link... links) {
        return new Reading("EDGE-1", AT, edge, AT, status, List.of(links), COMPANY);
    }

    private static Check check(String interfaceName, Health health) {
        return new Check("EDGE-1", interfaceName, health, AT, COMPANY);
    }

    @Test
    @DisplayName("A connected device is judged with each of its links")
    void of_ConnectedDevice_JudgesDeviceAndEachLink() {
        Reading connected = reading(EdgeState.CONNECTED, DeviceStatus.HEALTHY,
                new Link("GE1", "DISCONNECTED", AT, LinkStatus.FAILED),
                new Link("GE2", "STABLE", AT, LinkStatus.HEALTHY));

        assertEquals(
                List.of(check(null, Health.UP), check("GE1", Health.DOWN), check("GE2", Health.UP)),
                Check.of(connected));
    }

    @Test
    @DisplayName("An offline device speaks for its links")
    void of_OfflineDevice_MarksLinksUnknown() {
        Reading offline = reading(EdgeState.OFFLINE, DeviceStatus.OUTAGE,
                new Link("GE1", "DISCONNECTED", AT, LinkStatus.UNKNOWN));

        assertEquals(List.of(check(null, Health.DOWN), check("GE1", Health.UNKNOWN)), Check.of(offline));
    }

    @Test
    @DisplayName("A never-activated device is reported as not monitored, and its links as unknown")
    void of_NeverActivatedDevice_MarksDeviceNotMonitoredAndLinksUnknown() {
        Reading neverActivated = reading(EdgeState.NEVER_ACTIVATED, DeviceStatus.NOT_MONITORED,
                new Link("GE1", "DISCONNECTED", AT, LinkStatus.UNKNOWN));

        assertEquals(List.of(check(null, Health.NOT_MONITORED), check("GE1", Health.UNKNOWN)),
                Check.of(neverActivated));
    }

    @Test
    @DisplayName("A device is keyed by serial and a link by serial and interface")
    void key_DeviceAndLink_SerialAndSerialPipeInterface() {
        assertEquals(List.of("EDGE-1", "EDGE-1|GE1"),
                List.of(check(null, Health.UP).key(), check("GE1", Health.UP).key()));
    }

    @Test
    @DisplayName("A device holds five minutes and a link ten")
    void hold_DeviceAndLink_FiveAndTenMinutes() {
        assertEquals(List.of(Check.DEVICE_HOLD, Check.LINK_HOLD),
                List.of(check(null, Health.UP).hold(), check("GE1", Health.UP).hold()));
    }
}
