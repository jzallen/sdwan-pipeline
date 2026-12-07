package exercise.model;

/**
 * The raw state the vendor reports for an edge, travelling through unchanged
 * for audit.
 */
public enum EdgeState {
    CONNECTED,
    OFFLINE,
    NEVER_ACTIVATED
}
