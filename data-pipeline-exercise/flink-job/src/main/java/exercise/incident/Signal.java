package exercise.incident;

import java.time.Instant;
import java.util.Objects;

/**
 * What one reading or one timer says about a device or a link, before it is
 * compared with the hold's deadline.
 *
 * <p>{@code at} is when it was said: the reading's {@code observedAt}, or the
 * timer's time. {@code since} is the vendor's down-since time for a
 * {@link Kind#BAD} signal, and the recovery time for a {@link Kind#GOOD} one,
 * which is null when the vendor gives none (links never do).
 */
record Signal(Kind kind, Instant at, Instant since) {

    enum Kind {
        /** Down: the device is offline, or the link has failed. */
        BAD,
        /** Up again: the device is connected, or the link is stable. */
        GOOD,
        /** The event-time timer fired. */
        TIMER,
        /** Not to be judged: the device is never activated, or it is offline and speaks for its links. */
        CANCEL
    }

    Signal {
        Objects.requireNonNull(kind, "kind");
        Objects.requireNonNull(at, "at");
    }

    static Signal bad(Instant at, Instant downSince) {
        return new Signal(Kind.BAD, at, Objects.requireNonNull(downSince, "downSince"));
    }

    static Signal good(Instant at, Instant recoveredAt) {
        return new Signal(Kind.GOOD, at, recoveredAt);
    }

    static Signal timer(Instant at) {
        return new Signal(Kind.TIMER, at, null);
    }

    static Signal cancel(Instant at) {
        return new Signal(Kind.CANCEL, at, null);
    }
}
