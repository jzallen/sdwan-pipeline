package exercise.incident;

import exercise.model.Incident;
import java.io.Serializable;
import java.time.Instant;

/**
 * Decides when an outage becomes an incident, for one key: a device or one
 * link. It keeps no state of its own and knows nothing about Flink.
 *
 * <p>The state for a key is a {@link Hold}, or null while the key is healthy:
 * <ul>
 *   <li>A down check with no hold starts one. The caller registers a timer
 *       {@link Check#hold()} from now.</li>
 *   <li>A further down check changes nothing: the timer is not restarted.</li>
 *   <li>The timer firing on a pending hold opens the incident.</li>
 *   <li>An up check clears the hold. If an incident was open, it is resolved.</li>
 *   <li>An unknown check drops a pending hold. An open incident stays open.</li>
 * </ul>
 * The caller deletes the timer whenever the hold it was registered for ends.
 */
public final class IncidentRule {

    private IncidentRule() {
    }

    /**
     * What a key remembers while it is down: the first down check, which says
     * when the hold started and whom to name, and whether the incident has
     * been published.
     */
    public record Hold(Check firstDown, boolean open) implements Serializable {
    }

    /** The key's new hold (null when healthy) and the incident to emit, if any. */
    public record Result(Hold hold, Incident incident) {
    }

    public static Result onCheck(Hold hold, Check check) {
        return switch (check.health()) {
            case DOWN -> new Result(hold == null ? new Hold(check, false) : hold, null);
            case UP -> new Result(null, hold != null && hold.open() ? resolved(hold, check.at()) : null);
            case UNKNOWN -> new Result(hold != null && hold.open() ? hold : null, null);
        };
    }

    /** The hold timer fired at {@code now}. Only a pending hold opens. */
    public static Result onTimer(Hold hold, Instant now) {
        if (hold == null || hold.open()) {
            return new Result(hold, null);
        }
        Check first = hold.firstDown();
        return new Result(
                new Hold(first, true),
                Incident.opened(first.type(), first.serialNumber(), first.interfaceName(),
                        first.at(), now, first.company()));
    }

    private static Incident resolved(Hold hold, Instant at) {
        Check first = hold.firstDown();
        return Incident.resolved(
                first.type(), first.serialNumber(), first.interfaceName(), first.at(), at, first.company());
    }
}
