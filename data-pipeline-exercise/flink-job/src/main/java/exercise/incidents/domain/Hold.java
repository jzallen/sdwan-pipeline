package exercise.incidents.domain;

import java.time.Instant;

/**
 * What a key remembers while it is down. A key with no hold is healthy.
 *
 * <p>{@link #triggeringCheck()} is the down check that started this hold: the
 * first {@code DOWN} check {@link IncidentRule} applied for the key while it
 * had no hold. The rule drops checks that are not newer than the key's last
 * applied one, so this is also the earliest {@code observedAt} the key kept.
 * Later down checks don't replace it, and it is carried unchanged from
 * {@link Pending} to {@link Open}. The incident is built from it: its
 * {@code at()} becomes {@code startedAt}, and with the key it fixes the
 * {@code incidentId}, so {@code OPENED} and {@code RESOLVED} name the same
 * outage.
 *
 * <p>The type cannot enforce that rule: a {@code Hold} built anywhere else
 * holds whatever check it was given. The name says what the rule intends it
 * to be.
 */
public sealed interface Hold {

    /** The down check that started this hold. */
    Check triggeringCheck();

    /** When the hold runs out: the triggering check's time plus the key's hold. */
    default Instant deadline() {
        return triggeringCheck().at().plus(triggeringCheck().hold());
    }

    /** Down, and still waiting out its hold: no incident yet. */
    record Pending(Check triggeringCheck) implements Hold {
    }

    /** Down past its hold: the incident has been opened. */
    record Open(Check triggeringCheck) implements Hold {
    }
}
