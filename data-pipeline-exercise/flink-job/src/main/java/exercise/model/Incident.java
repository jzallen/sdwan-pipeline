package exercise.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonRawValue;
import com.fasterxml.jackson.core.JsonProcessingException;
import java.io.Serializable;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.time.Instant;

/**
 * One record on {@code network-incidents} (ADR-0002, "State machine and
 * incident contract"). Build it with {@link #opened} or {@link #resolved},
 * which derive {@code incidentId} and {@code durationSeconds}.
 *
 * <p>{@code incidentId} is the logical key ({@code serial} or
 * {@code serial|interface}), the type and the start epoch second, so a replay
 * of the topic gives the same id. {@code interfaceName} is null for a device
 * incident. {@code company} is the triggering reading's company JSON, or null.
 */
@JsonPropertyOrder({
        "incidentId", "event", "type", "serialNumber", "interface",
        "startedAt", "openedAt", "resolvedAt", "durationSeconds", "company"})
public record Incident(
        String incidentId,
        IncidentEvent event,
        IncidentType type,
        String serialNumber,
        @JsonProperty("interface") String interfaceName,
        Instant startedAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) Instant openedAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) Instant resolvedAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) Long durationSeconds,
        @JsonRawValue String company) implements Serializable {

    public static Incident opened(
            IncidentType type, String serialNumber, String interfaceName,
            Instant startedAt, Instant openedAt, String company) {
        return new Incident(
                id(type, serialNumber, interfaceName, startedAt), IncidentEvent.OPENED, type,
                serialNumber, interfaceName, startedAt, openedAt, null, null, company);
    }

    public static Incident resolved(
            IncidentType type, String serialNumber, String interfaceName,
            Instant startedAt, Instant resolvedAt, String company) {
        return new Incident(
                id(type, serialNumber, interfaceName, startedAt), IncidentEvent.RESOLVED, type,
                serialNumber, interfaceName, startedAt, null, resolvedAt,
                Duration.between(startedAt, resolvedAt).toSeconds(), company);
    }

    /** The JSON body of the {@code network-incidents} record. */
    public String toJson() {
        try {
            return Json.MAPPER.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static String id(
            IncidentType type, String serialNumber, String interfaceName, Instant startedAt) {
        String key = interfaceName == null ? serialNumber : serialNumber + "|" + interfaceName;
        return key + ":" + type + ":" + startedAt.getEpochSecond();
    }
}
