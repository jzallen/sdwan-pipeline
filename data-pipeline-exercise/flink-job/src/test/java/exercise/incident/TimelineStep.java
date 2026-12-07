package exercise.incident;

import exercise.model.Reading;
import java.time.Instant;

/**
 * One thing that reaches the keyed function: a reading arriving, or the
 * event-time timer firing.
 */
sealed interface TimelineStep {

    /** A reading as the job receives it, which is not always in the order taken. */
    record Arrival(Reading reading) implements TimelineStep {
    }

    /** The timer waking at {@code at}, the backstop for a silent edge. */
    record Tick(Instant at) implements TimelineStep {
    }
}
