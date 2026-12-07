package exercise.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.time.Instant;

/**
 * One WAN link of a reading. {@code state} is the vendor's raw state, kept as
 * given; {@code lastActive} is null when the record has none.
 */
public record Link(
        @JsonProperty("interface") String interfaceName,
        String state,
        Instant lastActive,
        LinkStatus linkStatus) implements Serializable {
}
