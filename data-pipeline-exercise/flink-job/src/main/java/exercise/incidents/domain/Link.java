package exercise.incidents.domain;

import java.time.Instant;

/**
 * One WAN link of a reading. {@code state} is the vendor's raw state, kept as
 * given; {@code lastActive} is null when the record has none.
 */
public record Link(String interfaceName, String state, Instant lastActive, LinkStatus linkStatus) {
}
