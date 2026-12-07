package exercise.incident;

import static exercise.incident.Phase.HEALTHY;
import static exercise.incident.Phase.OPEN;
import static exercise.incident.Phase.PENDING;
import static exercise.model.IncidentEvent.OPENED;
import static exercise.model.IncidentEvent.RESOLVED;

import exercise.model.IncidentEvent;
import java.util.List;

/**
 * The transition table of ADR-0002: from a state, on an input, to a state,
 * emitting these incident events in this order. It is the whole of the rules;
 * everything else only turns readings into inputs and events into records.
 */
record Transition(Phase to, List<IncidentEvent> emits) {

    static Transition next(Phase from, Input input) {
        return switch (from) {
            case HEALTHY -> switch (input) {
                case BAD -> to(PENDING);
                case BAD_PAST_DEADLINE -> to(OPEN, OPENED);
                case GOOD, GOOD_RECOVERED_PAST_DEADLINE -> to(HEALTHY);
                case TIMER, TIMER_PAST_DEADLINE -> to(HEALTHY);
                case CANCEL -> to(HEALTHY);
            };
            case PENDING -> switch (input) {
                case BAD -> to(PENDING);
                case BAD_PAST_DEADLINE -> to(OPEN, OPENED);
                case GOOD -> to(HEALTHY);
                case GOOD_RECOVERED_PAST_DEADLINE -> to(HEALTHY, OPENED, RESOLVED);
                case TIMER -> to(PENDING);
                case TIMER_PAST_DEADLINE -> to(OPEN, OPENED);
                case CANCEL -> to(HEALTHY);
            };
            case OPEN -> switch (input) {
                case BAD, BAD_PAST_DEADLINE -> to(OPEN);
                case GOOD, GOOD_RECOVERED_PAST_DEADLINE -> to(HEALTHY, RESOLVED);
                case TIMER, TIMER_PAST_DEADLINE -> to(OPEN);
                case CANCEL -> to(OPEN);
            };
        };
    }

    private static Transition to(Phase to, IncidentEvent... emits) {
        return new Transition(to, List.of(emits));
    }
}
