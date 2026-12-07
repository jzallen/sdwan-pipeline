package exercise.incident;

import exercise.model.DeviceStatus;
import exercise.model.EdgeState;
import exercise.model.Link;
import exercise.model.LinkStatus;
import exercise.model.Reading;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.TreeMap;

/**
 * A made-up life of one edge, turned into the steps the job would see: a true
 * device state that changes over time, a true state per link, a reading every
 * one to four minutes that reports those truths the way the vendor does, some
 * adjacent readings swapped so one arrives late, and timer ticks in between.
 *
 * <p>Built from lists of small numbers so a property can shrink a failing life
 * down to a short one.
 */
record EdgeTimeline(
        String serialNumber,
        List<TimelineStep> steps,
        NavigableMap<Instant, DeviceStatus> deviceTruth) {

    /** The first moment of the timeline, when the edge is connected and its links are up. */
    private static final Instant START = Instant.parse("2026-12-07T10:00:00Z");

    private static final List<String> INTERFACES = List.of("GE1", "GE2");

    private static final String COMPANY = """
            {"companyName":"Northwind Clinics","siteId":"SITE-1001",\
            "managementStatus":"Managed - Priority"}""";

    /** One in five readings is swapped with the next, so it arrives late. */
    private static final int SWAP_IN_HUNDRED = 20;

    static EdgeTimeline of(
            String serialNumber,
            List<Integer> deviceGaps, List<Integer> deviceChoices,
            List<Integer> firstLinkGaps, List<Integer> secondLinkGaps,
            List<Integer> readingGaps, List<Integer> swapRolls, List<Integer> tickMinutes) {
        NavigableMap<Instant, DeviceStatus> deviceTruth = deviceTruth(deviceGaps, deviceChoices);
        Map<String, NavigableMap<Instant, Boolean>> linkTruth = new LinkedHashMap<>();
        linkTruth.put(INTERFACES.get(0), linkTruth(firstLinkGaps));
        linkTruth.put(INTERFACES.get(1), linkTruth(secondLinkGaps));

        List<Reading> taken = new ArrayList<>();
        Instant observedAt = START;
        for (int gap : readingGaps) {
            observedAt = observedAt.plus(Duration.ofMinutes(gap));
            taken.add(reading(serialNumber, observedAt, deviceTruth, linkTruth));
        }
        return new EdgeTimeline(
                serialNumber,
                interleaveTicks(asTheyArrive(taken, swapRolls), tickMinutes),
                deviceTruth);
    }

    /** What the device really was at {@code when}. */
    DeviceStatus deviceStatusAt(Instant when) {
        Map.Entry<Instant, DeviceStatus> segment = deviceTruth.floorEntry(when);
        return segment == null ? deviceTruth.firstEntry().getValue() : segment.getValue();
    }

    /**
     * The true down times of the outages an incident must be opened for, and
     * opened from that very time:
     *
     * <ul>
     *   <li>the device was really down for at least the hold;
     *   <li>a reading taken at or after the deadline, while it was still down,
     *       was applied rather than dropped as late;
     *   <li>the reading applied just before the outage, if any, found the
     *       device healthy, so no hold was carried into it.
     * </ul>
     *
     * <p>The last condition is needed because a hold is never restarted. If the
     * poller misses a short recovery between two outages, the hold of the first
     * one is still running, and the incident opens from that earlier down time
     * (ADR-0002: a later bad reading only updates {@code lastObservedAt}).
     *
     * <p>A timer tick is not counted as the reading past the deadline. A tick
     * only opens a hold that already exists, and these ticks are interleaved by
     * position rather than merged by time, so a tick alone does not establish
     * that the hold had been started by then.
     */
    List<Instant> outagesThatMustBeOpened() {
        List<Instant> appliedAt = appliedReadingTimes();
        List<Instant> mustBeOpened = new ArrayList<>();
        for (Map.Entry<Instant, DeviceStatus> segment : deviceTruth.entrySet()) {
            if (segment.getValue() != DeviceStatus.OUTAGE) {
                continue;
            }
            Instant down = segment.getKey();
            Instant deadline = down.plus(IncidentStateMachine.DEVICE_HOLD);
            Instant up = deviceTruth.higherKey(down);
            if (up != null && up.isBefore(deadline)) {
                continue;
            }
            if (aHoldWasCarriedInto(appliedAt, down)) {
                continue;
            }
            boolean seenPastTheDeadline = appliedAt.stream().anyMatch(
                    taken -> !taken.isBefore(deadline) && (up == null || taken.isBefore(up)));
            if (seenPastTheDeadline) {
                mustBeOpened.add(down);
            }
        }
        return mustBeOpened;
    }

    /** True unless the reading applied just before {@code down} found the device healthy. */
    private boolean aHoldWasCarriedInto(List<Instant> appliedAt, Instant down) {
        Instant before = null;
        for (Instant taken : appliedAt) {
            if (taken.isBefore(down)) {
                before = taken;
            }
        }
        return before != null && deviceStatusAt(before) != DeviceStatus.HEALTHY;
    }

    /** The times of the readings the job judges, the late ones being dropped. */
    private List<Instant> appliedReadingTimes() {
        List<Instant> applied = new ArrayList<>();
        Instant newest = null;
        for (TimelineStep step : steps) {
            if (step instanceof TimelineStep.Arrival arrival) {
                Instant observedAt = arrival.reading().observedAt();
                if (newest == null || !observedAt.isBefore(newest)) {
                    applied.add(observedAt);
                    newest = observedAt;
                }
            }
        }
        return applied;
    }

    /**
     * What the device really was, from one segment to the next. Each change
     * picks a status other than the one before it.
     */
    private static NavigableMap<Instant, DeviceStatus> deviceTruth(
            List<Integer> gaps, List<Integer> choices) {
        NavigableMap<Instant, DeviceStatus> truth = new TreeMap<>();
        DeviceStatus status = DeviceStatus.HEALTHY;
        truth.put(START, status);
        Instant changedAt = START;
        for (int change = 0; change < gaps.size(); change++) {
            changedAt = changedAt.plus(Duration.ofMinutes(gaps.get(change)));
            status = otherThan(status, choices.get(change % choices.size()));
            truth.put(changedAt, status);
        }
        return truth;
    }

    private static DeviceStatus otherThan(DeviceStatus status, int choice) {
        List<DeviceStatus> others = new ArrayList<>(List.of(DeviceStatus.values()));
        others.remove(status);
        return others.get(Math.floorMod(choice, others.size()));
    }

    /** What one link really was: up at the start, then up and down in turn. */
    private static NavigableMap<Instant, Boolean> linkTruth(List<Integer> gaps) {
        NavigableMap<Instant, Boolean> truth = new TreeMap<>();
        boolean up = true;
        truth.put(START, up);
        Instant changedAt = START;
        for (int gap : gaps) {
            changedAt = changedAt.plus(Duration.ofMinutes(gap));
            up = !up;
            truth.put(changedAt, up);
        }
        return truth;
    }

    private static Reading reading(
            String serialNumber, Instant observedAt,
            NavigableMap<Instant, DeviceStatus> deviceTruth,
            Map<String, NavigableMap<Instant, Boolean>> linkTruth) {
        Map.Entry<Instant, DeviceStatus> device = deviceTruth.floorEntry(observedAt);
        DeviceStatus status = device.getValue();
        Instant edgeStateTime = device.getKey();
        List<Link> links = new ArrayList<>();
        // The poller publishes no links for an edge that was never activated.
        if (status != DeviceStatus.NOT_MONITORED) {
            for (Map.Entry<String, NavigableMap<Instant, Boolean>> link : linkTruth.entrySet()) {
                Map.Entry<Instant, Boolean> segment = link.getValue().floorEntry(observedAt);
                links.add(link(
                        link.getKey(), status, observedAt, edgeStateTime,
                        segment.getKey(), segment.getValue()));
            }
        }
        return new Reading(
                serialNumber, observedAt, edgeState(status), edgeStateTime, status, links, COMPANY);
    }

    private static Link link(
            String interfaceName, DeviceStatus status, Instant observedAt, Instant edgeStateTime,
            Instant changedAt, boolean up) {
        if (status == DeviceStatus.OUTAGE) {
            // The whole edge is unreachable, so the vendor can only say the link
            // is down and when it was last known to carry traffic.
            return new Link(
                    interfaceName, "DISCONNECTED", up ? edgeStateTime : changedAt,
                    LinkStatus.UNKNOWN);
        }
        return up
                ? new Link(interfaceName, "STABLE", observedAt, LinkStatus.HEALTHY)
                : new Link(interfaceName, "DISCONNECTED", changedAt, LinkStatus.FAILED);
    }

    private static EdgeState edgeState(DeviceStatus status) {
        return switch (status) {
            case HEALTHY -> EdgeState.CONNECTED;
            case OUTAGE -> EdgeState.OFFLINE;
            case NOT_MONITORED -> EdgeState.NEVER_ACTIVATED;
        };
    }

    /** Swaps some adjacent readings, which is how a stale snapshot arrives late. */
    private static List<Reading> asTheyArrive(List<Reading> taken, List<Integer> swapRolls) {
        List<Reading> arrivals = new ArrayList<>(taken);
        for (int position = 0; position + 1 < arrivals.size(); position++) {
            if (Math.floorMod(swapRolls.get(position % swapRolls.size()), 100) < SWAP_IN_HUNDRED) {
                Collections.swap(arrivals, position, position + 1);
                position++;
            }
        }
        return arrivals;
    }

    /** Spreads the timer ticks evenly through the arrivals, in time order. */
    private static List<TimelineStep> interleaveTicks(
            List<Reading> arrivals, List<Integer> tickMinutes) {
        List<Instant> ticks = tickMinutes.stream().sorted()
                .map(minute -> START.plus(Duration.ofMinutes(minute)))
                .toList();
        Map<Integer, List<Instant>> afterArrival = new HashMap<>();
        for (int tick = 0; tick < ticks.size(); tick++) {
            int position = (tick + 1) * arrivals.size() / (ticks.size() + 1);
            afterArrival.computeIfAbsent(position, p -> new ArrayList<>()).add(ticks.get(tick));
        }
        List<TimelineStep> steps = new ArrayList<>();
        for (int position = 0; position < arrivals.size(); position++) {
            steps.add(new TimelineStep.Arrival(arrivals.get(position)));
            for (Instant at : afterArrival.getOrDefault(position, List.of())) {
                steps.add(new TimelineStep.Tick(at));
            }
        }
        return steps;
    }
}
