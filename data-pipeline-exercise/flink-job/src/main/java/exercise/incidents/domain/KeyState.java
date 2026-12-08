package exercise.incidents.domain;

import java.time.Instant;

/**
 * What one key remembers between checks: its hold, if it is down, and the
 * {@code observedAt} of the last check it applied. A key that has never been
 * checked has no state at all (null).
 *
 * <p>{@code hold} is null while the key is healthy. {@code lastObservedAt} is
 * kept while healthy too, so a stale check can't start a hold for an outage
 * that a newer check has already shown to be over.
 */
public record KeyState(Hold hold, Instant lastObservedAt) {
}
