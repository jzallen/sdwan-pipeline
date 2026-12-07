package exercise.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.Serializable;
import java.time.Instant;

/**
 * One WAN link of a reading, with the raw state the vendor reported and the
 * status ADR-0001 derives from it.
 *
 * <p>{@code interface} is a Java keyword, so the JSON key is bound to {@link
 * #interfaceName()}.
 *
 * <p>{@code lastActive} is the deadline input of a link's 10-minute hold
 * (ADR-0002). It is null when the vendor reports no last-active time, and the
 * state machine then falls back to the first bad reading's {@code observedAt}.
 * {@code circuitId} and {@code carrier} come from the inventory and are null
 * for a link of an unmatched device.
 */
public record Link(
        @JsonProperty("interface") String interfaceName,
        LinkState state,
        Instant lastActive,
        LinkStatus linkStatus,
        String circuitId,
        String carrier) implements Serializable {

    public Link {
        RecordContract.required(interfaceName, "links[].interface", "a link of a reading");
        RecordContract.required(state, "links[].state", "a link of a reading");
        RecordContract.required(linkStatus, "links[].linkStatus", "a link of a reading");
    }
}
