package exercise.incident;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incident.Check.Health;
import exercise.incident.IncidentRule.Hold;
import exercise.incident.IncidentRule.Result;
import exercise.model.Incident;
import exercise.model.IncidentType;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class IncidentRuleTest {

    private static final String COMPANY = "{\"companyId\":\"C-NORTH\"}";

    private static Instant at(String time) {
        return Instant.parse("2026-12-07T" + time + ":00Z");
    }

    private static Check device(Health health, String time) {
        return new Check("EDGE-1", null, health, at(time), COMPANY);
    }

    private static Check link(Health health, String time) {
        return new Check("EDGE-1", "GE1", health, at(time), COMPANY);
    }

    @Test
    void aDownCheckOnAHealthyKeyStartsAHold() {
        Check down = device(Health.DOWN, "10:00");

        assertEquals(new Result(new Hold(down, false), null), IncidentRule.onCheck(null, down));
    }

    @Test
    void aFurtherDownCheckKeepsTheFirstOne() {
        Hold pending = new Hold(device(Health.DOWN, "10:00"), false);

        assertEquals(new Result(pending, null), IncidentRule.onCheck(pending, device(Health.DOWN, "10:03")));
    }

    @Test
    void anUpCheckBeforeTheTimerClearsTheHoldSilently() {
        Hold pending = new Hold(device(Health.DOWN, "10:00"), false);

        assertEquals(new Result(null, null), IncidentRule.onCheck(pending, device(Health.UP, "10:03")));
    }

    @Test
    void anUpCheckOnAHealthyKeyReportsNothing() {
        assertEquals(new Result(null, null), IncidentRule.onCheck(null, device(Health.UP, "10:00")));
    }

    @Test
    void theTimerOpensAPendingDeviceHoldFromItsFirstDownCheck() {
        Hold pending = new Hold(device(Health.DOWN, "10:00"), false);

        assertEquals(
                new Result(
                        new Hold(device(Health.DOWN, "10:00"), true),
                        Incident.opened(IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:05"), COMPANY)),
                IncidentRule.onTimer(pending, at("10:05")));
    }

    @Test
    void theTimerOpensAPendingLinkHoldAsALinkFailure() {
        Hold pending = new Hold(link(Health.DOWN, "10:00"), false);

        assertEquals(
                new Result(
                        new Hold(link(Health.DOWN, "10:00"), true),
                        Incident.opened(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY)),
                IncidentRule.onTimer(pending, at("10:10")));
    }

    @Test
    void theTimerOnAnOpenOrClearedKeyDoesNothing() {
        Hold open = new Hold(device(Health.DOWN, "10:00"), true);

        assertEquals(new Result(open, null), IncidentRule.onTimer(open, at("10:20")));
        assertEquals(new Result(null, null), IncidentRule.onTimer(null, at("10:20")));
    }

    @Test
    void aDownCheckOnAnOpenIncidentIsNotReportedAgain() {
        Hold open = new Hold(device(Health.DOWN, "10:00"), true);

        assertEquals(new Result(open, null), IncidentRule.onCheck(open, device(Health.DOWN, "10:06")));
    }

    @Test
    void theFirstUpCheckAfterAnOpenIncidentResolvesIt() {
        Hold open = new Hold(device(Health.DOWN, "10:00"), true);

        assertEquals(
                new Result(null,
                        Incident.resolved(IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:09"), COMPANY)),
                IncidentRule.onCheck(open, device(Health.UP, "10:09")));
    }

    @Test
    void anUnknownCheckDropsAPendingHold() {
        Hold pending = new Hold(link(Health.DOWN, "10:00"), false);

        assertEquals(new Result(null, null), IncidentRule.onCheck(pending, link(Health.UNKNOWN, "10:03")));
    }

    @Test
    void anUnknownCheckLeavesAnOpenIncidentOpen() {
        Hold open = new Hold(link(Health.DOWN, "10:00"), true);

        assertEquals(new Result(open, null), IncidentRule.onCheck(open, link(Health.UNKNOWN, "10:12")));
    }
}
