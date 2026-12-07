package exercise.incident;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * One device's or one link's wait for an incident: the vendor's down-since time
 * and the moment the hold period has run. A {@code PENDING} hold is not news
 * yet; an {@code OPEN} hold has its {@code OPENED} record on
 * {@code network-incidents}. No hold at all means healthy.
 *
 * <p>Built with {@link #pending}, which derives the deadline from the hold
 * period, so a hold can never end before the device went down.
 */
public record Hold(Phase phase, Instant startedAt, Instant deadline) implements Serializable {

    public Hold {
        Objects.requireNonNull(phase, "phase");
        Objects.requireNonNull(startedAt, "startedAt");
        Objects.requireNonNull(deadline, "deadline");
        if (deadline.isBefore(startedAt)) {
            throw new IllegalArgumentException(
                    "hold deadline " + deadline + " is before its start " + startedAt
                            + ": a hold ends once its period has run, so it cannot end before the"
                            + " device went down. Build it with Hold.pending(startedAt, period) so"
                            + " the deadline is derived from the start.");
        }
    }

    /** A fresh hold counting {@code period} from the vendor's down-since time. */
    public static Hold pending(Instant startedAt, Duration period) {
        return new Hold(Phase.PENDING, startedAt, startedAt.plus(period));
    }

    public boolean isPending() {
        return phase == Phase.PENDING;
    }

    public boolean isOpen() {
        return phase == Phase.OPEN;
    }

    /** True when this hold is still pending and {@code at} has reached its deadline. */
    public boolean dueAt(Instant at) {
        return isPending() && !at.isBefore(deadline);
    }

    /** The same hold reported as an incident, keeping its start and deadline. */
    public Hold opened() {
        return new Hold(Phase.OPEN, startedAt, deadline);
    }
}
