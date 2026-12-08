package exercise.incidents.domain;

import java.util.Optional;

/**
 * Everything the caller has to act on after one check or one timer: the key's
 * next hold (null when healthy), the incident to publish, if any, and what to
 * do with the hold timer.
 */
public record Decision(Hold next, Optional<Incident> incident, TimerInstruction timer) {

    static Decision of(Hold next, TimerInstruction timer) {
        return new Decision(next, Optional.empty(), timer);
    }

    static Decision publishing(Hold next, Incident incident, TimerInstruction timer) {
        return new Decision(next, Optional.of(incident), timer);
    }
}
