package exercise.incidents.domain;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/**
 * The parts of one {@code network-events} record that the incident hold rules
 * use. Every other field of the record is dropped when it is decoded.
 *
 * <p>{@code company} is the record's company object as raw JSON, copied onto
 * incidents as it is, or null for an unmatched serial. {@code links} is never
 * null.
 */
public record Reading(
        String serialNumber,
        Instant observedAt,
        DeviceStatus deviceStatus,
        List<Link> links,
        String company) {

    public Reading {
        Objects.requireNonNull(serialNumber, "serialNumber");
        Objects.requireNonNull(observedAt, "observedAt");
        links = links == null ? List.of() : List.copyOf(links);
    }
}
