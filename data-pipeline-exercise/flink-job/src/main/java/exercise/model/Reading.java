package exercise.model;

import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import org.apache.flink.api.common.typeinfo.TypeInfo;

/**
 * The parts of one {@code network-events} record (ADR-0001) that the hold
 * rules of ADR-0002 use. Other fields are not read.
 *
 * <p>{@code edgeStateTime} is null when the record has none. {@code company}
 * is the record's company object as raw JSON, copied onto incidents as it is,
 * or null for an unmatched serial. {@code links} is never null.
 */
@TypeInfo(ReadingTypeInfoFactory.class)
public record Reading(
        String serialNumber,
        Instant observedAt,
        EdgeState edgeState,
        Instant edgeStateTime,
        DeviceStatus deviceStatus,
        List<Link> links,
        @JsonDeserialize(using = Json.Raw.class) String company) implements Serializable {

    public Reading {
        Objects.requireNonNull(serialNumber, "serialNumber");
        Objects.requireNonNull(observedAt, "observedAt");
        links = links == null ? List.of() : List.copyOf(links);
    }
}
