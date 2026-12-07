package exercise.incident;

import exercise.model.DeviceStatus;
import exercise.model.EdgeState;
import exercise.model.Link;
import exercise.model.LinkStatus;
import exercise.model.Reading;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@code network-events} readings of one device, as the vendor's poller
 * publishes them: an offline edge reports {@code OFFLINE} with the time it went
 * down, and its links report {@code UNKNOWN} because the device speaks for
 * them.
 */
record Readings(String serialNumber, String company) {

    /** The day every time in these tests belongs to. */
    private static final LocalDate DAY = LocalDate.parse("2026-12-07");

    static Readings forDevice(String serialNumber) {
        return new Readings(serialNumber, null);
    }

    /** A time on 2026-12-07, written as the feature file writes it. */
    static Instant at(String timeOfDay) {
        return LocalDateTime.of(DAY, LocalTime.parse(timeOfDay)).toInstant(ZoneOffset.UTC);
    }

    Readings withCompany(String company) {
        return new Readings(serialNumber, company);
    }

    Reading offline(Instant observedAt, Instant since, Link... links) {
        return new Reading(
                serialNumber, observedAt, EdgeState.OFFLINE, since, DeviceStatus.OUTAGE,
                List.of(links), company);
    }

    Reading connected(Instant observedAt, Instant since, Link... links) {
        return new Reading(
                serialNumber, observedAt, EdgeState.CONNECTED, since, DeviceStatus.HEALTHY,
                List.of(links), company);
    }

    /** A never-activated edge, which the poller publishes without any links. */
    Reading neverActivated(Instant observedAt) {
        return new Reading(
                serialNumber, observedAt, EdgeState.NEVER_ACTIVATED, null,
                DeviceStatus.NOT_MONITORED, List.of(), company);
    }

    /** A link carrying traffic: the vendor reports its last activity as now. */
    static Link stable(String interfaceName, Instant observedAt) {
        return new Link(interfaceName, "STABLE", observedAt, LinkStatus.HEALTHY);
    }

    static Link disconnected(String interfaceName, Instant lastActive) {
        return new Link(interfaceName, "DISCONNECTED", lastActive, LinkStatus.FAILED);
    }

    /** A failed link the vendor reports without any last activity. */
    static Link disconnectedSinceUnknown(String interfaceName) {
        return new Link(interfaceName, "DISCONNECTED", null, LinkStatus.FAILED);
    }

    /** A link of an offline edge: down, but not judged on its own account. */
    static Link disconnectedWhileOffline(String interfaceName, Instant lastActive) {
        return new Link(interfaceName, "DISCONNECTED", lastActive, LinkStatus.UNKNOWN);
    }

    /** Link holds in the order a reading lists their interfaces. */
    static Map<String, Hold> holds(
            String firstInterface, Hold firstHold, String secondInterface, Hold secondHold) {
        Map<String, Hold> holds = new LinkedHashMap<>();
        holds.put(firstInterface, firstHold);
        holds.put(secondInterface, secondHold);
        return holds;
    }
}
