package exercise.incident;

import exercise.model.Incident;
import java.util.List;
import java.util.Objects;

/**
 * What one reading or one timer did to an edge: the state afterwards, the
 * incidents to write to {@code network-incidents} in the order they happened,
 * and whether the reading was dropped for being older than one already applied.
 *
 * <p>A dropped reading leaves the state exactly as it was and reports nothing,
 * which the constructor refuses to contradict; the flag is there so the job can
 * count it in a metric.
 */
public record Outcome(IncidentState state, List<Incident> incidents, boolean dropped) {

    public Outcome {
        Objects.requireNonNull(state, "state");
        incidents = incidents == null ? List.of() : List.copyOf(incidents);
        if (dropped && !incidents.isEmpty()) {
            throw new IllegalArgumentException(
                    "a dropped reading reported " + incidents.size() + " incident(s), the first"
                            + " being " + incidents.get(0).incidentId() + ": a reading older than"
                            + " one already applied is not judged at all, so it can report"
                            + " nothing. Report it with Outcome.late(state), which keeps the state"
                            + " as it was and reports no incident.");
        }
    }

    static Outcome late(IncidentState state) {
        return new Outcome(state, List.of(), true);
    }

    static Outcome of(IncidentState state, List<Incident> incidents) {
        return new Outcome(state, incidents, false);
    }
}
