package exercise.incidents.domain;

import exercise.incidents.domain.Hold.Open;
import exercise.incidents.domain.Hold.Pending;
import exercise.incidents.domain.TimerInstruction.Start;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * Decides when an outage becomes an incident, for one key: a device or one
 * link. It keeps no state of its own and knows nothing about Flink; it returns
 * a {@link Decision} that the caller carries out. All times are reading times
 * ({@code observedAt}), so the same checks always give the same decisions,
 * however fast they are read (ADR-0003).
 *
 * <ul>
 *   <li>A check not newer than the key's last applied check is dropped.</li>
 *   <li>A pending hold whose deadline the check has reached opens first, with
 *       {@code openedAt} at the deadline. The check is then applied to the
 *       open incident.</li>
 *   <li>A down check on a healthy key starts a {@link Pending} hold and a
 *       timer at its deadline, {@link Check#hold()} after the check.</li>
 *   <li>A further down check changes nothing: the timer is not restarted.</li>
 *   <li>The timer firing on a pending hold opens the incident.</li>
 *   <li>An up check clears the hold and cancels its timer. If an incident was
 *       open, it is resolved.</li>
 *   <li>A link's unknown check drops a pending hold and cancels its timer. An
 *       open incident stays open.</li>
 *   <li>A device's not-monitored check changes nothing: a pending hold and
 *       its timer carry on, and an open incident stays open.</li>
 * </ul>
 */
public final class IncidentRule {

    private IncidentRule() {
    }

    /** {@code state} is the key's current state, or null when it has never been checked. */
    public static Decision onCheck(KeyState state, Check check) {
        if (state != null && !check.at().isAfter(state.lastObservedAt())) {
            return Decision.dropped(state);
        }
        Hold hold = state == null ? null : state.hold();
        List<Incident> incidents = new ArrayList<>();
        boolean openedOnEvidence = false;
        if (hold instanceof Pending pending && !check.at().isBefore(pending.deadline())) {
            incidents.add(opened(pending));
            hold = new Open(pending.triggeringCheck());
            openedOnEvidence = true;
        }

        Hold next = hold;
        TimerInstruction timer = TimerInstruction.KEEP;
        switch (check.health()) {
            case DOWN -> {
                if (hold == null) {
                    next = new Pending(check);
                    timer = new Start(next.deadline());
                }
            }
            case UP -> {
                if (hold instanceof Open open) {
                    incidents.add(resolved(open, check.at()));
                }
                next = null;
                timer = hold == null ? TimerInstruction.KEEP : TimerInstruction.CANCEL;
            }
            case UNKNOWN -> {
                if (hold instanceof Pending) {
                    next = null;
                    timer = TimerInstruction.CANCEL;
                }
            }
            case NOT_MONITORED -> {
                // No information: the hold and its timer carry on.
            }
        }
        if (openedOnEvidence) {
            timer = TimerInstruction.CANCEL;
        }
        return Decision.of(new KeyState(next, check.at()), incidents, timer);
    }

    /** The hold timer fired at {@code now}. Only a pending hold past its deadline opens. */
    public static Decision onTimer(KeyState state, Instant now) {
        if (state == null || !(state.hold() instanceof Pending pending) || now.isBefore(pending.deadline())) {
            return Decision.of(state, List.of(), TimerInstruction.KEEP);
        }
        return Decision.of(
                new KeyState(new Open(pending.triggeringCheck()), state.lastObservedAt()),
                List.of(opened(pending)),
                TimerInstruction.KEEP);
    }

    private static Incident opened(Pending pending) {
        Check trigger = pending.triggeringCheck();
        return Incident.opened(trigger.type(), trigger.serialNumber(), trigger.interfaceName(),
                trigger.at(), pending.deadline(), trigger.company());
    }

    private static Incident resolved(Open open, Instant at) {
        Check trigger = open.triggeringCheck();
        return Incident.resolved(
                trigger.type(), trigger.serialNumber(), trigger.interfaceName(), trigger.at(), at, trigger.company());
    }
}
