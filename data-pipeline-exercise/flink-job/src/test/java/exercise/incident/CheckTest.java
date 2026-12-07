package exercise.incident;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incident.Check.Health;
import exercise.model.DeviceStatus;
import exercise.model.EdgeState;
import exercise.model.Link;
import exercise.model.LinkStatus;
import exercise.model.Reading;
import java.time.Instant;
import java.util.List;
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
    void aConnectedDeviceIsJudgedWithEachOfItsLinks() {
        Reading connected = reading(EdgeState.CONNECTED, DeviceStatus.HEALTHY,
                new Link("GE1", "DISCONNECTED", AT, LinkStatus.FAILED),
                new Link("GE2", "STABLE", AT, LinkStatus.HEALTHY));

        assertEquals(
                List.of(check(null, Health.UP), check("GE1", Health.DOWN), check("GE2", Health.UP)),
                Check.of(connected));
    }

    @Test
    void anOfflineDeviceSpeaksForItsLinks() {
        Reading offline = reading(EdgeState.OFFLINE, DeviceStatus.OUTAGE,
                new Link("GE1", "DISCONNECTED", AT, LinkStatus.UNKNOWN));

        assertEquals(List.of(check(null, Health.DOWN), check("GE1", Health.UNKNOWN)), Check.of(offline));
    }

    @Test
    void aNeverActivatedDeviceIsNotJudged() {
        Reading neverActivated = reading(EdgeState.NEVER_ACTIVATED, DeviceStatus.NOT_MONITORED);

        assertEquals(List.of(check(null, Health.UNKNOWN)), Check.of(neverActivated));
    }

    @Test
    void aDeviceIsKeyedBySerialAndALinkBySerialAndInterface() {
        assertEquals(List.of("EDGE-1", "EDGE-1|GE1"),
                List.of(check(null, Health.UP).key(), check("GE1", Health.UP).key()));
    }

    @Test
    void aDeviceHoldsFiveMinutesAndALinkTen() {
        assertEquals(List.of(Check.DEVICE_HOLD, Check.LINK_HOLD),
                List.of(check(null, Health.UP).hold(), check("GE1", Health.UP).hold()));
    }
}
