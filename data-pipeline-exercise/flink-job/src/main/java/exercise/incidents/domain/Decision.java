package exercise.incidents.domain;

import java.util.Optional;

/**
 * Everything the caller has to act on after one check or one timer: the key's
 * resulting hold (null when healthy), the incident to publish, if any, and what to
 * do with the hold timer.
 */
public record Decision(Hold resultingHold, Optional<Incident> incident, TimerInstruction timer) {

    static Decision of(Hold resultingHold, TimerInstruction timer) {
        return new Decision(resultingHold, Optional.empty(), timer);
    }

    static Decision publishing(Hold resultingHold, Incident incident, TimerInstruction timer) {
        return new Decision(resultingHold, Optional.of(incident), timer);
    }
}
