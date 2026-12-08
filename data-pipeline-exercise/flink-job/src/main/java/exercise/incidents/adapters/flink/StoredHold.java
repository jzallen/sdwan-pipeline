package exercise.incidents.adapters.flink;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Hold;

/**
 * A {@link Hold} as Flink keeps it in state. Flink describes a record of plain
 * fields with its own serializer, but not a sealed interface, which would fall
 * back to Kryo.
 *
 * <p>{@code triggeringCheck} is {@link Hold#triggeringCheck()}, kept as it is.
 */
public record StoredHold(Check triggeringCheck, boolean isOpen) {

    static StoredHold of(Hold hold) {
        return hold == null ? null : new StoredHold(hold.triggeringCheck(), hold instanceof Hold.Open);
    }

    static Hold toDomain(StoredHold stored) {
        if (stored == null) {
            return null;
        }
        return stored.isOpen() ? new Hold.Open(stored.triggeringCheck()) : new Hold.Pending(stored.triggeringCheck());
    }
}
