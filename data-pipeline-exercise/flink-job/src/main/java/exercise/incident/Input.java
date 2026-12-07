package exercise.incident;

import java.time.Duration;

/**
 * The inputs of the state machine: a {@link Signal} sorted by where it falls
 * against the hold's deadline, so that the transition table needs no
 * conditions of its own.
 */
enum Input {
    /** Down, before the deadline. */
    BAD,
    /** Down, at or past the deadline. */
    BAD_PAST_DEADLINE,
    /** Up, having recovered before the deadline, or at a time the vendor didn't give. */
    GOOD,
    /** Up, having recovered at or past the deadline: the outage outlasted the hold. */
    GOOD_RECOVERED_PAST_DEADLINE,
    /** The timer fired before the deadline. */
    TIMER,
    /** The timer fired at or past the deadline. */
    TIMER_PAST_DEADLINE,
    /** Not to be judged. */
    CANCEL;

    /**
     * Sorts a signal against the deadline of {@code hold}. With no hold yet, a
     * bad signal is compared with the deadline its own down-since time would
     * set, so a reading that is already past it opens at once.
     */
    static Input of(Signal signal, Hold hold, Duration period) {
        return switch (signal.kind()) {
            case BAD -> {
                Hold judged = hold != null ? hold : Hold.pending(signal.since(), period);
                yield judged.reachedBy(signal.at()) ? BAD_PAST_DEADLINE : BAD;
            }
            case GOOD -> hold != null && signal.since() != null && hold.reachedBy(signal.since())
                    ? GOOD_RECOVERED_PAST_DEADLINE
                    : GOOD;
            case TIMER -> hold != null && hold.reachedBy(signal.at()) ? TIMER_PAST_DEADLINE : TIMER;
            case CANCEL -> CANCEL;
        };
    }
}
