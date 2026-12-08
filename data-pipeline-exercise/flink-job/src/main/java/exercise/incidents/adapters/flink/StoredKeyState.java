package exercise.incidents.adapters.flink;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Hold;
import exercise.incidents.domain.KeyState;
import java.time.Instant;

/**
 * A {@link KeyState} as Flink keeps it in state. Flink describes a record of
 * plain fields with its own serializer, but not a sealed interface, which would
 * fall back to Kryo.
 *
 * <p>{@code triggeringCheck} is the hold's {@link Hold#triggeringCheck()}, or
 * null when the key is healthy; {@code isOpen} is then false.
 */
public record StoredKeyState(Check triggeringCheck, boolean isOpen, Instant lastObservedAt) {

    static StoredKeyState of(KeyState state) {
        if (state == null) {
            return null;
        }
        Hold hold = state.hold();
        return new StoredKeyState(
                hold == null ? null : hold.triggeringCheck(), hold instanceof Hold.Open, state.lastObservedAt());
    }

    static KeyState toDomain(StoredKeyState stored) {
        if (stored == null) {
            return null;
        }
        Check trigger = stored.triggeringCheck();
        Hold hold = trigger == null ? null : stored.isOpen() ? new Hold.Open(trigger) : new Hold.Pending(trigger);
        return new KeyState(hold, stored.lastObservedAt());
    }
}
