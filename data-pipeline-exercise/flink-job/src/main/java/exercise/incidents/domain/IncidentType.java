package exercise.incidents.domain;

/**
 * What an incident is about: the whole device, or one of its WAN links.
 */
public enum IncidentType {
    DEVICE_OUTAGE,
    LINK_FAILURE
}
