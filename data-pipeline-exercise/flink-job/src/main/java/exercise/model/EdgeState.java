package exercise.model;

/**
 * The raw state the vendor reports for an edge, travelling through unchanged
 * for audit (ADR-0001, "Record contract on {@code network-events}").
 */
public enum EdgeState {
    CONNECTED,
    OFFLINE,
    NEVER_ACTIVATED
}
