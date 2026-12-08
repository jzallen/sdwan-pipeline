package exercise.incidents.domain;

import java.util.List;

/**
 * Everything the caller has to act on after one check or one timer: the key's
 * resulting state, the incidents to publish in order, and what to do with the
 * hold timer.
 *
 * <p>{@code stale} is true when the check was dropped because it was not newer
 * than the key's last applied check. The state is then unchanged, and nothing
 * is published.
 */
public record Decision(KeyState resultingState, List<Incident> incidents, TimerInstruction timer, boolean stale) {

    public Decision {
        incidents = List.copyOf(incidents);
    }

    static Decision of(KeyState resultingState, List<Incident> incidents, TimerInstruction timer) {
        return new Decision(resultingState, incidents, timer, false);
    }

    static Decision dropped(KeyState unchanged) {
        return new Decision(unchanged, List.of(), TimerInstruction.KEEP, true);
    }
}
