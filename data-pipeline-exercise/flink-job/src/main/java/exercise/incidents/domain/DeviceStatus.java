package exercise.incidents.domain;

/**
 * What a reading says about the device: it is up, it is down, or it is not
 * something to judge, so no outage timer applies.
 */
public enum DeviceStatus {
    HEALTHY,
    OUTAGE,
    NOT_MONITORED
}
