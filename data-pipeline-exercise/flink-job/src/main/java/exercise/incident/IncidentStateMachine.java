package exercise.incident;

import exercise.model.DeviceStatus;
import exercise.model.Incident;
import exercise.model.IncidentEvent;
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
 * <p>The rules themselves are the table in {@link Transition}. This class turns
 * a reading or a timer into one {@link Signal} for the device and one per link,
 * steps each through the table, and builds the incident records the table
 * asks for. It keeps no state of its own and knows nothing about Flink.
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
     * reading has reached this serial yet. A reading older than the last one
     * applied is dropped.
     */
    public static Outcome apply(IncidentState state, Reading reading) {
        Objects.requireNonNull(reading, "reading");
        IncidentState known = state == null ? IncidentState.initial(reading.serialNumber()) : state;
        if (known.device().isLate(reading.observedAt())) {
            return Outcome.late(known);
        }
        Instant at = reading.observedAt();
        boolean connected = reading.deviceStatus() == DeviceStatus.HEALTHY;
        List<Incident> incidents = new ArrayList<>();

        DeviceState device = known.device().observed(at, reading.company());
        device = device.withHold(step(device, null, device.hold(), deviceSignal(reading), incidents));
        if (connected) {
            device = device.recovered(stateChangedAt(reading));
        }

        Map<String, Hold> links = new LinkedHashMap<>(known.links());
        if (connected) {
            for (Link link : reading.links()) {
                Signal signal = linkSignal(device, link, at);
                if (signal != null) {
                    String name = link.interfaceName();
                    put(links, name, step(device, name, links.get(name), signal, incidents));
                }
            }
        } else {
            // An offline device speaks for its links, and a never-activated one
            // is not monitored, so every link hold is cancelled: pending ones
            // are dropped, open ones stay open.
            for (Map.Entry<String, Hold> link : known.links().entrySet()) {
                put(links, link.getKey(),
                        step(device, link.getKey(), link.getValue(), Signal.cancel(at), incidents));
            }
        }
        return Outcome.of(new IncidentState(device, links), incidents);
    }

    /**
     * Fires the timer at {@code at} for the device and every link, which opens
     * each hold whose deadline has passed. Incidents name the company of the
     * last reading applied, and the device comes before its links.
     */
    public static Outcome openDue(IncidentState state, Instant at) {
        Objects.requireNonNull(state, "state");
        Objects.requireNonNull(at, "at");
        List<Incident> incidents = new ArrayList<>();
        DeviceState device = state.device();
        device = device.withHold(step(device, null, device.hold(), Signal.timer(at), incidents));
        Map<String, Hold> links = new LinkedHashMap<>();
        for (Map.Entry<String, Hold> link : state.links().entrySet()) {
            put(links, link.getKey(),
                    step(device, link.getKey(), link.getValue(), Signal.timer(at), incidents));
        }
        return Outcome.of(new IncidentState(device, links), incidents);
    }

    /** What a reading says about the device. */
    private static Signal deviceSignal(Reading reading) {
        Instant at = reading.observedAt();
        return switch (reading.deviceStatus()) {
            case OUTAGE -> Signal.bad(at, stateChangedAt(reading));
            case HEALTHY -> Signal.good(at, reading.edgeStateTime());
            case NOT_MONITORED -> Signal.cancel(at);
        };
    }

    /**
     * What a reading of a connected device says about one link, or null when it
     * says nothing. A failed link is held from no earlier than the device's
     * recovery. A link reports no recovery time, so a stable link can only
     * resolve an incident already open, never open one.
     */
    private static Signal linkSignal(DeviceState device, Link link, Instant at) {
        return switch (link.linkStatus()) {
            case FAILED -> Signal.bad(at, device.earliestLinkStart(
                    link.lastActive() == null ? at : link.lastActive()));
            case HEALTHY -> Signal.good(at, null);
            case UNKNOWN -> null;
        };
    }

    /**
     * Steps the device ({@code interfaceName} null) or one link through the
     * transition table, adds the incidents it emits, and returns its new hold,
     * which is null once it is healthy.
     */
    private static Hold step(
            DeviceState device, String interfaceName, Hold hold, Signal signal, List<Incident> incidents) {
        Duration period = interfaceName == null ? DEVICE_HOLD : LINK_HOLD;
        Phase from = hold == null ? Phase.HEALTHY : hold.phase();
        Transition transition = Transition.next(from, Input.of(signal, hold, period));

        // The hold the transition is about: the one already running, or the one
        // a first bad signal starts.
        Hold subject = hold != null || signal.kind() != Signal.Kind.BAD
                ? hold
                : Hold.pending(signal.since(), period);
        for (IncidentEvent event : transition.emits()) {
            incidents.add(incident(device, interfaceName, subject, event, signal.at()));
        }
        return switch (transition.to()) {
            case HEALTHY -> null;
            case PENDING -> subject;
            case OPEN -> subject.opened();
        };
    }

    private static Incident incident(
            DeviceState device, String interfaceName, Hold hold, IncidentEvent event, Instant at) {
        IncidentType type = interfaceName == null ? IncidentType.DEVICE_OUTAGE : IncidentType.LINK_FAILURE;
        return switch (event) {
            case OPENED -> Incident.opened(
                    type, device.serialNumber(), interfaceName, hold.startedAt(), at, device.company());
            case RESOLVED -> Incident.resolved(
                    type, device.serialNumber(), interfaceName, hold.startedAt(), at, device.company());
        };
    }

    private static void put(Map<String, Hold> links, String interfaceName, Hold hold) {
        if (hold == null) {
            links.remove(interfaceName);
        } else {
            links.put(interfaceName, hold);
        }
    }

    /**
     * When the vendor says the device last changed state: the down-since time of
     * an outage, or the recovery time of a healthy reading. A reading with none
     * falls back to its own {@code observedAt}.
     */
    private static Instant stateChangedAt(Reading reading) {
        return reading.edgeStateTime() == null ? reading.observedAt() : reading.edgeStateTime();
    }
}
