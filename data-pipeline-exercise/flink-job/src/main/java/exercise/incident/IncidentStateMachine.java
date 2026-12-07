package exercise.incident;

import exercise.model.Incident;
import exercise.model.IncidentType;
import exercise.model.Link;
import exercise.model.Reading;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * The hold rules of ADR-0002 for one edge: a device outage must last
 * {@link #DEVICE_HOLD} and a link failure {@link #LINK_HOLD}, counted from the
 * vendor's down-since time, before an incident is opened.
 *
 * <p>{@link #apply} judges one reading and opens an incident on the evidence of
 * that reading, because the watermark trails the readings. {@link #openDue} is
 * the timer backstop for an edge that has stopped reporting. The machine keeps
 * no state of its own and knows nothing about Flink.
 */
public final class IncidentStateMachine {

    /** How long a device outage must last before it is an incident. */
    public static final Duration DEVICE_HOLD = Duration.ofMinutes(5);

    /** How long a link failure must last before it is an incident. */
    public static final Duration LINK_HOLD = Duration.ofMinutes(10);

    private IncidentStateMachine() {
    }

    /**
     * Judges one reading against the edge's state. A null state means no
     * reading has reached this serial yet.
     */
    public static Outcome apply(IncidentState state, Reading reading) {
        Objects.requireNonNull(reading, "reading");
        IncidentState known = state == null ? IncidentState.initial(reading.serialNumber()) : state;
        if (known.device().isLate(reading.observedAt())) {
            return Outcome.late(known);
        }
        DeviceState device = known.device().observed(reading.observedAt(), reading.company());
        return switch (reading.deviceStatus()) {
            case OUTAGE -> whileOffline(device, known.links(), reading);
            case HEALTHY -> whileHealthy(device, known.links(), reading);
            case NOT_MONITORED -> whileNotMonitored(device, known.links());
        };
    }

    /**
     * Opens every hold whose deadline has passed by {@code at}, naming the
     * company of the last reading applied. This is what the event-time timer
     * calls, so it reports the device before its links.
     */
    public static Outcome openDue(IncidentState state, Instant at) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(at, "at");
        DeviceState device = state.device();
        List<Incident> incidents = new ArrayList<>();
        if (device.hold() != null && device.hold().dueAt(at)) {
            Hold opened = device.hold().opened();
            incidents.add(deviceIncident(device, opened, at));
            device = device.withHold(opened);
        }
        Map<String, Hold> links = new LinkedHashMap<>();
        for (Map.Entry<String, Hold> link : state.links().entrySet()) {
            Hold hold = link.getValue();
            if (hold.dueAt(at)) {
                hold = hold.opened();
                incidents.add(linkIncident(device, link.getKey(), hold, at));
            }
            links.put(link.getKey(), hold);
        }
        return Outcome.of(new IncidentState(device, links), incidents);
    }

    private static Outcome whileOffline(
            DeviceState device, Map<String, Hold> links, Reading reading) {
        List<Incident> incidents = new ArrayList<>();
        Hold hold = device.hold() == null
                ? Hold.pending(stateChangedAt(reading), DEVICE_HOLD)
                : device.hold();
        if (hold.dueAt(reading.observedAt())) {
            hold = hold.opened();
            incidents.add(deviceIncident(device, hold, reading.observedAt()));
        }
        // The device outage is the root cause, so a link still on hold is
        // dropped without a word and the reading's link statuses, which the
        // vendor reports as UNKNOWN, start no new hold. A link incident that
        // was already open stays open rather than be falsely resolved.
        return Outcome.of(
                new IncidentState(device.withHold(hold), withoutPendingHolds(links)), incidents);
    }

    private static Outcome whileHealthy(
            DeviceState device, Map<String, Hold> links, Reading reading) {
        List<Incident> incidents = new ArrayList<>();
        Hold hold = device.hold();
        if (hold != null) {
            // A recovery at or past the deadline is the first news of an outage
            // that outlasted the hold, so it is both opened and resolved.
            boolean outlastedTheHold =
                    reading.edgeStateTime() != null && hold.dueAt(reading.edgeStateTime());
            if (outlastedTheHold) {
                incidents.add(deviceIncident(device, hold.opened(), reading.observedAt()));
            }
            if (hold.isOpen() || outlastedTheHold) {
                incidents.add(Incident.resolved(
                        IncidentType.DEVICE_OUTAGE, device.serialNumber(), null,
                        hold.startedAt(), reading.observedAt(), device.company()));
            }
        }
        // Every healthy reading says when the device became connected, so it is
        // the floor for a link hold whatever happened before it. Taking it only
        // when a hold was running would lose the floor whenever a reading in
        // between cancelled that hold, such as a never-activated one.
        DeviceState healthy = device.recovered(stateChangedAt(reading));
        Map<String, Hold> updated = new LinkedHashMap<>(links);
        for (Link link : reading.links()) {
            judge(healthy, updated, link, reading, incidents);
        }
        return Outcome.of(new IncidentState(healthy, updated), incidents);
    }

    private static Outcome whileNotMonitored(DeviceState device, Map<String, Hold> links) {
        // Never activated is nothing to judge: pending holds are dropped
        // silently and it is not a recovery, so an open incident stays open
        // until the device is seen connected.
        Hold hold = device.hold() != null && device.hold().isOpen() ? device.hold() : null;
        return Outcome.of(
                new IncidentState(device.withHold(hold), withoutPendingHolds(links)), List.of());
    }

    private static void judge(
            DeviceState device, Map<String, Hold> links, Link link, Reading reading,
            List<Incident> incidents) {
        switch (link.linkStatus()) {
            case FAILED -> {
                Hold hold = links.get(link.interfaceName());
                if (hold == null) {
                    hold = Hold.pending(
                            device.earliestLinkStart(lastActive(link, reading)), LINK_HOLD);
                }
                if (hold.dueAt(reading.observedAt())) {
                    hold = hold.opened();
                    incidents.add(
                            linkIncident(device, link.interfaceName(), hold, reading.observedAt()));
                }
                links.put(link.interfaceName(), hold);
            }
            case HEALTHY -> {
                // A link reports no recovery time, so a healthy link can only
                // cancel a pending hold silently.
                Hold hold = links.remove(link.interfaceName());
                if (hold != null && hold.isOpen()) {
                    incidents.add(Incident.resolved(
                            IncidentType.LINK_FAILURE, device.serialNumber(), link.interfaceName(),
                            hold.startedAt(), reading.observedAt(), device.company()));
                }
            }
            // A link is UNKNOWN only while its device speaks for it, so it says
            // nothing about the link either way.
            case UNKNOWN -> {
            }
        }
    }

    private static Incident deviceIncident(DeviceState device, Hold hold, Instant openedAt) {
        return Incident.opened(
                IncidentType.DEVICE_OUTAGE, device.serialNumber(), null,
                hold.startedAt(), openedAt, device.company());
    }

    private static Incident linkIncident(
            DeviceState device, String interfaceName, Hold hold, Instant openedAt) {
        return Incident.opened(
                IncidentType.LINK_FAILURE, device.serialNumber(), interfaceName,
                hold.startedAt(), openedAt, device.company());
    }

    private static Map<String, Hold> withoutPendingHolds(Map<String, Hold> links) {
        Map<String, Hold> open = new LinkedHashMap<>();
        for (Map.Entry<String, Hold> link : links.entrySet()) {
            if (link.getValue().isOpen()) {
                open.put(link.getKey(), link.getValue());
            }
        }
        return open;
    }

    /**
     * When the vendor says the device last changed state: the down-since time of
     * an outage, or the recovery time of a healthy reading. A reading with none
     * falls back to its own {@code observedAt}.
     */
    private static Instant stateChangedAt(Reading reading) {
        return reading.edgeStateTime() == null ? reading.observedAt() : reading.edgeStateTime();
    }

    private static Instant lastActive(Link link, Reading reading) {
        return link.lastActive() == null ? reading.observedAt() : link.lastActive();
    }
}
