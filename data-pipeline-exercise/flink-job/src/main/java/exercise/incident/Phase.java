package exercise.incident;

/**
 * The three states of the incident state machine, for a device or for one
 * link: up, waiting out its hold period, or reported as an incident.
 *
 * <p>Only {@code PENDING} and {@code OPEN} are stored, as a {@link Hold}. A
 * device or link with no hold is {@code HEALTHY}.
 */
public enum Phase {
    HEALTHY,
    PENDING,
    OPEN
}
