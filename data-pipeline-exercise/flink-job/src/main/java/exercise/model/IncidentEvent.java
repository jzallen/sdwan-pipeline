package exercise.model;

/**
 * What an incident record announces: the incident has been opened, or the
 * problem it names is over (ADR-0002, "State machine and incident contract").
 */
public enum IncidentEvent {
    OPENED,
    RESOLVED
}
