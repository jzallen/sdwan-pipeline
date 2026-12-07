package exercise.incident;

/**
 * Where a hold has got to: it is still waiting out its period, or its incident
 * has already been written to {@code network-incidents}.
 */
public enum Phase {
    PENDING,
    OPEN
}
