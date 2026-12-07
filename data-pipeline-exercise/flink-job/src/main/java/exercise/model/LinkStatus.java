package exercise.model;

/**
 * What a reading says about one WAN link: it is up, it has failed, or its
 * device is offline and speaks for it, so the link itself is not judged
 * (ADR-0001).
 */
public enum LinkStatus {
    HEALTHY,
    FAILED,
    UNKNOWN
}
