package exercise.incidents.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check.Health;
import exercise.incidents.domain.Hold.Open;
import exercise.incidents.domain.Hold.Pending;
import exercise.incidents.domain.TimerInstruction.Start;
import java.time.Instant;
import java.util.List;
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

    private static KeyState state(Hold hold, String lastObservedAt) {
        return new KeyState(hold, at(lastObservedAt));
    }

    private static Decision decision(KeyState state, TimerInstruction timer, Incident... incidents) {
        return new Decision(state, List.of(incidents), timer, false);
    }

    private static Incident deviceOpened(String startedAt, String openedAt) {
        return Incident.opened(IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at(startedAt), at(openedAt), COMPANY);
    }

    private static Incident deviceResolved(String startedAt, String resolvedAt) {
        return Incident.resolved(IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at(startedAt), at(resolvedAt), COMPANY);
    }

    @Test
    @DisplayName("A down check on a new device starts a hold and a timer five minutes later")
    void onCheck_DownOnNewDevice_StartsPendingHoldAndTimerAtDeadline() {
        Check down = device(Health.DOWN, "10:00");

        assertEquals(
                decision(state(new Pending(down), "10:00"), new Start(at("10:05"))),
                IncidentRule.onCheck(null, down));
    }

    @Test
    @DisplayName("A down check on a healthy link starts a hold and a timer ten minutes later")
    void onCheck_DownOnHealthyLink_StartsPendingHoldAndTimerAtDeadline() {
        Check down = link(Health.DOWN, "10:00");

        assertEquals(
                decision(state(new Pending(down), "10:00"), new Start(at("10:10"))),
                IncidentRule.onCheck(state(null, "09:57"), down));
    }

    @Test
    @DisplayName("A further down check keeps the triggering check and the running timer")
    void onCheck_DownWhilePending_KeepsFirstDownAndTimer() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(pending, "10:03"), TimerInstruction.KEEP),
                IncidentRule.onCheck(state(pending, "10:00"), device(Health.DOWN, "10:03")));
    }

    @Test
    @DisplayName("An up check before the deadline clears the hold silently and cancels the timer")
    void onCheck_UpWhilePending_ClearsHoldAndCancelsTimer() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(null, "10:03"), TimerInstruction.CANCEL),
                IncidentRule.onCheck(state(pending, "10:00"), device(Health.UP, "10:03")));
    }

    @Test
    @DisplayName("An up check on a healthy key reports nothing but remembers its time")
    void onCheck_UpOnHealthyKey_RecordsObservedAt() {
        assertEquals(
                decision(state(null, "10:00"), TimerInstruction.KEEP),
                IncidentRule.onCheck(null, device(Health.UP, "10:00")));
    }

    @Test
    @DisplayName("A check older than the key's last one is dropped")
    void onCheck_OlderThanLastApplied_IsDroppedAsStale() {
        KeyState healthy = state(null, "10:06");

        assertEquals(
                new Decision(healthy, List.of(), TimerInstruction.KEEP, true),
                IncidentRule.onCheck(healthy, device(Health.DOWN, "10:03")));
    }

    @Test
    @DisplayName("A check with the same time as the key's last one is dropped")
    void onCheck_SameTimeAsLastApplied_IsDroppedAsStale() {
        KeyState pending = state(new Pending(device(Health.DOWN, "10:00")), "10:00");

        assertEquals(
                new Decision(pending, List.of(), TimerInstruction.KEEP, true),
                IncidentRule.onCheck(pending, device(Health.UP, "10:00")));
    }

    @Test
    @DisplayName("An up check at or past the deadline opens the incident, then resolves it")
    void onCheck_UpPastDeadlineWhilePending_OpensThenResolves() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(null, "10:06"), TimerInstruction.CANCEL,
                        deviceOpened("10:00", "10:05"), deviceResolved("10:00", "10:06")),
                IncidentRule.onCheck(state(pending, "10:03"), device(Health.UP, "10:06")));
    }

    @Test
    @DisplayName("A down check at the deadline opens the incident and cancels the timer")
    void onCheck_DownAtDeadlineWhilePending_OpensAndCancelsTimer() {
        Check trigger = device(Health.DOWN, "10:00");

        assertEquals(
                decision(state(new Open(trigger), "10:05"), TimerInstruction.CANCEL, deviceOpened("10:00", "10:05")),
                IncidentRule.onCheck(state(new Pending(trigger), "10:03"), device(Health.DOWN, "10:05")));
    }

    @Test
    @DisplayName("A link's unknown check past the deadline opens the incident and keeps it open")
    void onCheck_LinkUnknownPastDeadlineWhilePending_OpensAndStaysOpen() {
        Check trigger = link(Health.DOWN, "10:00");

        assertEquals(
                decision(state(new Open(trigger), "10:11"), TimerInstruction.CANCEL,
                        Incident.opened(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY)),
                IncidentRule.onCheck(state(new Pending(trigger), "10:06"), link(Health.UNKNOWN, "10:11")));
    }

    @Test
    @DisplayName("The timer opens a pending device hold with openedAt at the deadline")
    void onTimer_PendingDeviceHold_OpensDeviceOutageAtDeadline() {
        Check trigger = device(Health.DOWN, "10:00");

        assertEquals(
                decision(state(new Open(trigger), "10:03"), TimerInstruction.KEEP, deviceOpened("10:00", "10:05")),
                IncidentRule.onTimer(state(new Pending(trigger), "10:03"), at("10:05")));
    }

    @Test
    @DisplayName("The timer opens a pending link hold as a link failure")
    void onTimer_PendingLinkHold_OpensLinkFailure() {
        Check trigger = link(Health.DOWN, "10:00");

        assertEquals(
                decision(state(new Open(trigger), "10:00"), TimerInstruction.KEEP,
                        Incident.opened(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY)),
                IncidentRule.onTimer(state(new Pending(trigger), "10:00"), at("10:10")));
    }

    @Test
    @DisplayName("A timer before the deadline does nothing")
    void onTimer_BeforeDeadline_ChangesNothing() {
        KeyState pending = state(new Pending(device(Health.DOWN, "10:00")), "10:00");

        assertEquals(decision(pending, TimerInstruction.KEEP), IncidentRule.onTimer(pending, at("10:04")));
    }

    @Test
    @DisplayName("The timer on an open incident does nothing")
    void onTimer_OpenHold_ChangesNothing() {
        KeyState open = state(new Open(device(Health.DOWN, "10:00")), "10:06");

        assertEquals(decision(open, TimerInstruction.KEEP), IncidentRule.onTimer(open, at("10:20")));
    }

    @Test
    @DisplayName("The timer on a healthy key does nothing")
    void onTimer_HealthyKey_ChangesNothing() {
        KeyState healthy = state(null, "10:03");

        assertEquals(decision(healthy, TimerInstruction.KEEP), IncidentRule.onTimer(healthy, at("10:20")));
    }

    @Test
    @DisplayName("A down check on an open incident is not reported again")
    void onCheck_DownWhileOpen_ChangesNothing() {
        Hold open = new Open(device(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(open, "10:09"), TimerInstruction.KEEP),
                IncidentRule.onCheck(state(open, "10:06"), device(Health.DOWN, "10:09")));
    }

    @Test
    @DisplayName("The first up check after an open incident resolves it")
    void onCheck_UpWhileOpen_ResolvesIncident() {
        Hold open = new Open(device(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(null, "10:09"), TimerInstruction.CANCEL, deviceResolved("10:00", "10:09")),
                IncidentRule.onCheck(state(open, "10:06"), device(Health.UP, "10:09")));
    }

    @Test
    @DisplayName("A link's unknown check drops a pending hold and cancels its timer")
    void onCheck_UnknownWhilePending_ClearsHoldAndCancelsTimer() {
        Hold pending = new Pending(link(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(null, "10:03"), TimerInstruction.CANCEL),
                IncidentRule.onCheck(state(pending, "10:00"), link(Health.UNKNOWN, "10:03")));
    }

    @Test
    @DisplayName("A link's unknown check leaves an open incident open")
    void onCheck_UnknownWhileOpen_KeepsIncidentOpen() {
        Hold open = new Open(link(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(open, "10:12"), TimerInstruction.KEEP),
                IncidentRule.onCheck(state(open, "10:10"), link(Health.UNKNOWN, "10:12")));
    }

    @Test
    @DisplayName("A device's not-monitored check keeps a pending hold and its timer")
    void onCheck_NotMonitoredWhilePending_KeepsHoldAndTimer() {
        Hold pending = new Pending(device(Health.DOWN, "10:00"));

        assertEquals(
                decision(state(pending, "10:03"), TimerInstruction.KEEP),
                IncidentRule.onCheck(state(pending, "10:00"), device(Health.NOT_MONITORED, "10:03")));
    }

    @Test
    @DisplayName("Down, not monitored, down again: one hold from the first down check")
    void onCheck_DownNotMonitoredDown_KeepsFirstTrigger() {
        Check first = device(Health.DOWN, "10:00");
        KeyState afterGlitch = IncidentRule.onCheck(
                IncidentRule.onCheck(null, first).resultingState(), device(Health.NOT_MONITORED, "10:03"))
                .resultingState();

        assertEquals(
                decision(state(new Open(first), "10:06"), TimerInstruction.CANCEL, deviceOpened("10:00", "10:05")),
                IncidentRule.onCheck(afterGlitch, device(Health.DOWN, "10:06")));
    }
}
