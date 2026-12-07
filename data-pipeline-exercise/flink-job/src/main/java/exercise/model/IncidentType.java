package exercise.model;

/**
 * What an incident is about: the whole device, or one of its WAN links
 * (ADR-0002, "State machine and incident contract").
 */
public enum IncidentType {
    DEVICE_OUTAGE,
    LINK_FAILURE
}
