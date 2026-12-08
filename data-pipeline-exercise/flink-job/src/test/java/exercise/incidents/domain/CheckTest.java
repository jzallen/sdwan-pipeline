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

    private static Reading reading(DeviceStatus status, Link... links) {
        return new Reading("EDGE-1", AT, status, List.of(links), COMPANY);
    }

    private static Check check(String interfaceName, Health health) {
        return new Check("EDGE-1", interfaceName, health, AT, COMPANY);
    }

    @Test
    @DisplayName("A healthy device is judged with each of its links")
    void of_HealthyDevice_JudgesDeviceAndEachLink() {
        Reading healthy = reading(DeviceStatus.HEALTHY,
                new Link("GE1", LinkStatus.FAILED),
                new Link("GE2", LinkStatus.HEALTHY));

        assertEquals(
                List.of(check(null, Health.UP), check("GE1", Health.DOWN), check("GE2", Health.UP)),
                Check.of(healthy));
    }

    @Test
    @DisplayName("A device in outage speaks for its links")
    void of_DeviceInOutage_MarksLinksUnknown() {
        Reading inOutage = reading(DeviceStatus.OUTAGE, new Link("GE1", LinkStatus.UNKNOWN));

        assertEquals(List.of(check(null, Health.DOWN), check("GE1", Health.UNKNOWN)), Check.of(inOutage));
    }

    @Test
    @DisplayName("A device the vendor doesn't monitor is reported as not monitored, and its links as unknown")
    void of_NotMonitoredDevice_MarksItNotMonitoredAndLinksUnknown() {
        Reading notMonitored = reading(DeviceStatus.NOT_MONITORED, new Link("GE1", LinkStatus.UNKNOWN));

        assertEquals(List.of(check(null, Health.NOT_MONITORED), check("GE1", Health.UNKNOWN)),
                Check.of(notMonitored));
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
