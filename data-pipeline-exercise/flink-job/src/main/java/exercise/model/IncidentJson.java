package exercise.model;

import com.fasterxml.jackson.core.JacksonException;

/**
 * Writes one {@link Incident} as the JSON body of a {@code network-incidents}
 * record (ADR-0002, "State machine and incident contract").
 *
 * <p>The fields come in the order the contract lists them. {@code interface}
 * and {@code company} are always there, null when the incident has none, so a
 * consumer reading a device incident or an unmatched device finds the key it
 * expects. {@code openedAt} is only on an {@code OPENED} record, and {@code
 * resolvedAt} and {@code durationSeconds} only on a {@code RESOLVED} one; the
 * other record leaves them out rather than carrying a null the consumer has to
 * interpret. {@link Incident}'s constructor is what makes those three null on
 * the record they do not belong to.
 */
public final class IncidentJson {

    private IncidentJson() {
    }

    /** The given incident as the JSON a consumer of the topic reads. */
    public static String toJson(Incident incident) {
        try {
            return Json.MAPPER.writeValueAsString(incident);
        } catch (JacksonException impossible) {
            throw new IllegalStateException(
                    "Incident " + incident.incidentId() + " could not be written as JSON: "
                            + impossible.getMessage() + ". Every field of an incident is a "
                            + "string, an enum, an Instant, a long or a Company, all of "
                            + "which this mapper writes, so this is a defect in "
                            + "exercise.model, not in the data. Fix the field this message "
                            + "names in Incident or Company.",
                    impossible);
        }
    }
}
