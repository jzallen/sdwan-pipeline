package exercise.incidents.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check.Health;
import exercise.incidents.domain.Hold.Open;
import exercise.incidents.domain.Hold.Pending;
import exercise.incidents.domain.TimerInstruction.Start;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.DisplayName;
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

    private static Decision withoutIncident(Hold resultingHold, TimerInstruction timer) {
        return new Decision(resultingHold, Optional.empty(), timer);
    }

    @Test
    @DisplayName("A down check on a healthy device starts a hold and a five-minute timer")
    void onCheck_DownOnHealthyDevice_StartsPendingHoldAndFiveMinuteTimer() {
        Check down = device(Health.DOWN, "10:00");

        assertEquals(withoutIncident(new Pending(down), new Start(Duration.ofMinutes(5))), IncidentRule.onCheck(null, down));
    }

    @Test
    @DisplayName("A down check on a healthy link starts a hold and a ten-minute timer")
    void onCheck_DownOnHealthyLink_StartsPendingHoldAndTenMinuteTimer() {
        Check down = link(Health.DOWN, "10:00");

        assertEquals(withoutIncident(new Pending(down), new Start(Duration.ofMinutes(10))), IncidentRule.onCheck(null, down));
    }

    @Test
    @DisplayName("A further down check keeps the triggering check and the running timer")
    void onCheck_DownWhilePending_KeepsFirstDownAndTimer() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(withoutIncident(pending, TimerInstruction.KEEP), IncidentRule.onCheck(pending, device(Health.DOWN, "10:03")));
    }

    @Test
    @DisplayName("An up check before the timer clears the hold silently and cancels the timer")
    void onCheck_UpWhilePending_ClearsHoldAndCancelsTimer() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(withoutIncident(null, TimerInstruction.CANCEL), IncidentRule.onCheck(pending, device(Health.UP, "10:03")));
    }

    @Test
    @DisplayName("An up check on a healthy key reports nothing")
    void onCheck_UpOnHealthyKey_ChangesNothing() {
        assertEquals(withoutIncident(null, TimerInstruction.KEEP), IncidentRule.onCheck(null, device(Health.UP, "10:00")));
    }

    @Test
    @DisplayName("The timer opens a pending device hold from its triggering check")
    void onTimer_PendingDeviceHold_OpensDeviceOutage() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(
                new Decision(
                        new Open(device(Health.DOWN, "10:00")),
                        Optional.of(Incident.opened(
                                IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:05"), COMPANY)),
                        TimerInstruction.KEEP),
                IncidentRule.onTimer(pending, at("10:05")));
    }

    @Test
    @DisplayName("The timer opens a pending link hold as a link failure")
    void onTimer_PendingLinkHold_OpensLinkFailure() {
        Hold pending = new Pending(link(Health.DOWN, "10:00"));

        assertEquals(
                new Decision(
                        new Open(link(Health.DOWN, "10:00")),
                        Optional.of(Incident.opened(
                                IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY)),
                        TimerInstruction.KEEP),
                IncidentRule.onTimer(pending, at("10:10")));
    }

    @Test
    @DisplayName("The timer on an open incident does nothing")
    void onTimer_OpenHold_ChangesNothing() {
        Hold open = new Open(device(Health.DOWN, "10:00"));

        assertEquals(withoutIncident(open, TimerInstruction.KEEP), IncidentRule.onTimer(open, at("10:20")));
    }

    @Test
    @DisplayName("The timer on a cleared key does nothing")
    void onTimer_HealthyKey_ChangesNothing() {
        assertEquals(withoutIncident(null, TimerInstruction.KEEP), IncidentRule.onTimer(null, at("10:20")));
    }

    @Test
    @DisplayName("A down check on an open incident is not reported again")
    void onCheck_DownWhileOpen_ChangesNothing() {
        Hold open = new Open(device(Health.DOWN, "10:00"));

        assertEquals(withoutIncident(open, TimerInstruction.KEEP), IncidentRule.onCheck(open, device(Health.DOWN, "10:06")));
    }

    @Test
    @DisplayName("The first up check after an open incident resolves it")
    void onCheck_UpWhileOpen_ResolvesIncident() {
        Hold open = new Open(device(Health.DOWN, "10:00"));

        assertEquals(
                new Decision(
                        null,
                        Optional.of(Incident.resolved(
                                IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:09"), COMPANY)),
                        TimerInstruction.CANCEL),
                IncidentRule.onCheck(open, device(Health.UP, "10:09")));
    }

    @Test
    @DisplayName("An unknown check drops a pending hold and cancels its timer")
    void onCheck_UnknownWhilePending_ClearsHoldAndCancelsTimer() {
        Hold pending = new Pending(link(Health.DOWN, "10:00"));

        assertEquals(withoutIncident(null, TimerInstruction.CANCEL), IncidentRule.onCheck(pending, link(Health.UNKNOWN, "10:03")));
    }

    @Test
    @DisplayName("An unknown check leaves an open incident open")
    void onCheck_UnknownWhileOpen_KeepsIncidentOpen() {
        Hold open = new Open(link(Health.DOWN, "10:00"));

        assertEquals(withoutIncident(open, TimerInstruction.KEEP), IncidentRule.onCheck(open, link(Health.UNKNOWN, "10:12")));
    }
}
