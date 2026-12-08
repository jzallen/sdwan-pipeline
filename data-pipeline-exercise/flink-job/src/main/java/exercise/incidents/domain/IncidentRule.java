package exercise.incidents.domain;

import exercise.incidents.domain.Hold.Open;
import exercise.incidents.domain.Hold.Pending;
import exercise.incidents.domain.TimerInstruction.Start;
import java.time.Instant;

/**
 * Decides when an outage becomes an incident, for one key: a device or one
 * link. It keeps no state of its own and knows nothing about Flink; it returns
 * a {@link Decision} that the caller carries out.
 *
 * <ul>
 *   <li>A down check on a healthy key starts a {@link Pending} hold and a
 *       timer {@link Check#hold()} from now.</li>
 *   <li>A further down check changes nothing: the timer is not restarted.</li>
 *   <li>The timer firing on a pending hold opens the incident.</li>
 *   <li>An up check clears the hold and cancels its timer. If an incident was
 *       open, it is resolved.</li>
 *   <li>An unknown check drops a pending hold and cancels its timer. An open
 *       incident stays open.</li>
 * </ul>
 */
public final class IncidentRule {

    private IncidentRule() {
    }

    /** {@code hold} is the key's current hold, or null when it is healthy. */
    public static Decision onCheck(Hold hold, Check check) {
        return switch (check.health()) {
            case DOWN -> hold == null
                    ? Decision.of(new Pending(check), new Start(check.hold()))
                    : Decision.of(hold, TimerInstruction.KEEP);
            case UP -> hold instanceof Open open
                    ? Decision.publishing(null, resolved(open, check.at()), TimerInstruction.CANCEL)
                    : clear(hold);
            case UNKNOWN -> hold instanceof Open ? Decision.of(hold, TimerInstruction.KEEP) : clear(hold);
        };
    }

    /** The hold timer fired at {@code now}. Only a pending hold opens. */
    public static Decision onTimer(Hold hold, Instant now) {
        if (!(hold instanceof Pending pending)) {
            return Decision.of(hold, TimerInstruction.KEEP);
        }
        Check trigger = pending.triggeringCheck();
        return Decision.publishing(
                new Open(trigger),
                Incident.opened(trigger.type(), trigger.serialNumber(), trigger.interfaceName(),
                        trigger.at(), now, trigger.company()),
                TimerInstruction.KEEP);
    }

    /** Ends a pending hold, or leaves a healthy key as it is. */
    private static Decision clear(Hold hold) {
        return Decision.of(null, hold == null ? TimerInstruction.KEEP : TimerInstruction.CANCEL);
    }

    private static Incident resolved(Open open, Instant at) {
        Check trigger = open.triggeringCheck();
        return Incident.resolved(
                trigger.type(), trigger.serialNumber(), trigger.interfaceName(), trigger.at(), at, trigger.company());
    }
}
