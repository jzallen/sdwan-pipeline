package exercise.incident;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

/**
 * What one edge remembers between readings: how far its readings have got, the
 * company to name on an incident, its device hold, and when it last came back
 * from one.
 *
 * <p>{@code lastObservedAt} is null until the first reading and is what makes a
 * later arrival late. {@code company} is the last applied reading's company
 * JSON, which the timer needs when it opens an incident with no reading in
 * hand. {@code hold} is null while the device is healthy. {@code recoveredAt}
 * is when the last healthy reading said the device became connected, null until
 * one arrives, and it floors the hold of a link that is still down.
 */
public record DeviceState(
        String serialNumber,
        Instant lastObservedAt,
        String company,
        Hold hold,
        Instant recoveredAt) implements Serializable {

    public DeviceState {
        Objects.requireNonNull(serialNumber, "serialNumber");
    }

    /** The state of an edge no reading has reached yet. */
    public static DeviceState unseen(String serialNumber) {
        return new DeviceState(serialNumber, null, null, null, null);
    }

    /** True for a reading older than the newest one already applied. */
    public boolean isLate(Instant observedAt) {
        return lastObservedAt != null && observedAt.isBefore(lastObservedAt);
    }

    /** This state with the reading's time and company taken as the latest. */
    public DeviceState observed(Instant observedAt, String company) {
        return new DeviceState(serialNumber, observedAt, company, hold, recoveredAt);
    }

    public DeviceState withHold(Hold hold) {
        return new DeviceState(serialNumber, lastObservedAt, company, hold, recoveredAt);
    }

    /** This state remembering {@code at} as the time the device was last seen to come back. */
    public DeviceState recovered(Instant at) {
        return new DeviceState(serialNumber, lastObservedAt, company, hold, at);
    }

    /**
     * When a link hold may start: no earlier than the device's own recovery, so
     * a link still down after an outage is held from the recovery rather than
     * from a time the whole edge was unreachable.
     */
    public Instant earliestLinkStart(Instant lastActive) {
        return recoveredAt != null && recoveredAt.isAfter(lastActive) ? recoveredAt : lastActive;
    }
}
