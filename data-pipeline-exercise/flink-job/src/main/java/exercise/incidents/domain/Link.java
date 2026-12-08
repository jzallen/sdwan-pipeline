package exercise.incidents.domain;

/**
 * One WAN link of a reading: the interface it runs on, and what the reading
 * says about its health.
 */
public record Link(String interfaceName, LinkStatus linkStatus) {
}
