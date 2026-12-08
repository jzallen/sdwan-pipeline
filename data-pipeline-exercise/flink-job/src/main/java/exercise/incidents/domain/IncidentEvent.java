package exercise.incidents.domain;

/**
 * What an incident record announces: the incident has been opened, or the
 * problem it names is over.
 */
public enum IncidentEvent {
    OPENED,
    RESOLVED
}
