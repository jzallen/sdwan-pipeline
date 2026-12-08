package exercise.incidents.domain;

import java.time.Duration;
import java.time.Instant;

/**
 * An incident announcement: one has opened, or the problem it names is over.
 * Build it with {@link #opened} or {@link #resolved}, which derive
 * {@code incidentId} and {@code durationSeconds}.
 *
 * <p>{@code incidentId} is the logical key ({@code serial} or
 * {@code serial|interface}), the type and the start epoch second, so a replay
 * of the topic gives the same id. {@code interfaceName} is null for a device
 * incident. {@code company} is the triggering reading's company JSON, or null.
 * {@code openedAt} is set only on {@code OPENED}; {@code resolvedAt} and
 * {@code durationSeconds} only on {@code RESOLVED}.
 */
public record Incident(
        String incidentId,
        IncidentEvent event,
        IncidentType type,
        String serialNumber,
        String interfaceName,
        Instant startedAt,
        Instant openedAt,
        Instant resolvedAt,
        Long durationSeconds,
        String company) {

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

    private static String id(
            IncidentType type, String serialNumber, String interfaceName, Instant startedAt) {
        String key = interfaceName == null ? serialNumber : serialNumber + "|" + interfaceName;
        return key + ":" + type + ":" + startedAt.getEpochSecond();
    }
}
