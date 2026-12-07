package exercise.model;

/**
 * The raw state the vendor reports for one WAN link, travelling through
 * unchanged for audit (ADR-0001).
 */
public enum LinkState {
    STABLE,
    DISCONNECTED
}
