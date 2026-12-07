package exercise.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;

/**
 * One record on {@code network-incidents}: a device outage or a link failure
 * has been opened, or the one that was open is over (ADR-0002, "State machine
 * and incident contract").
 *
 * <p>Build one with {@link #opened} or {@link #resolved}. They derive the two
 * fields a caller must not get wrong:
 *
 * <ul>
 *   <li>{@code incidentId} is the logical key, the type and the start second,
 *       for example {@code SIM-1-00010|GE1:LINK_FAILURE:1764850000}. It is
 *       derived from the incident itself, so a replay of the topic produces the
 *       same id and a consumer can deduplicate on it.</li>
 *   <li>{@code durationSeconds} is {@code resolvedAt} minus {@code startedAt},
 *       and only a resolved incident has one.</li>
 * </ul>
 *
 * <p>The constructor refuses an incident that contradicts the contract: a
 * device incident carrying an interface, a link incident without one, an id
 * that is not the derived one, an opened incident with a resolution or a
 * resolved incident without one. Each of those is a mistake in the state
 * machine, not a reading, so it is an {@link IllegalArgumentException} rather
 * than a value.
 *
 * <p>{@code interfaceName} is null for a device incident, and {@code company}
 * is null when the triggering reading matched no inventory row.
 */
@JsonPropertyOrder({
        "incidentId",
        "event",
        "type",
        "serialNumber",
        "interface",
        "startedAt",
        "openedAt",
        "resolvedAt",
        "durationSeconds",
        "company"})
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
        Company company) implements Serializable {

    public Incident {
        required(event, "event");
        required(type, "type");
        required(serialNumber, "serialNumber");
        required(startedAt, "startedAt");
        refuseMismatchedInterface(type, interfaceName);
        refuseForeignIdentity(incidentId, type, serialNumber, interfaceName, startedAt);
        refuseMismatchedEvent(event, openedAt, resolvedAt, durationSeconds);
        refuseWrongDuration(event, startedAt, resolvedAt, durationSeconds);
    }

    /**
     * An incident that has just been opened, triggered by the reading or timer
     * at {@code openedAt}.
     *
     * @param interfaceName the failed link's interface, null for a device
     * @param startedAt     the vendor's down-since time
     */
    public static Incident opened(
            IncidentType type,
            String serialNumber,
            String interfaceName,
            Instant startedAt,
            Instant openedAt,
            Company company) {
        return new Incident(
                identity(type, serialNumber, interfaceName, startedAt),
                IncidentEvent.OPENED,
                type,
                serialNumber,
                interfaceName,
                startedAt,
                openedAt,
                null,
                null,
                company);
    }

    /**
     * The end of the incident that started at {@code startedAt}, triggered by
     * the reading at {@code resolvedAt}, carrying how long it lasted.
     *
     * @param interfaceName the recovered link's interface, null for a device
     * @param startedAt     the vendor's down-since time, as the opened record carried it
     */
    public static Incident resolved(
            IncidentType type,
            String serialNumber,
            String interfaceName,
            Instant startedAt,
            Instant resolvedAt,
            Company company) {
        return new Incident(
                identity(type, serialNumber, interfaceName, startedAt),
                IncidentEvent.RESOLVED,
                type,
                serialNumber,
                interfaceName,
                startedAt,
                null,
                resolvedAt,
                elapsedSeconds(startedAt, resolvedAt),
                company);
    }

    /**
     * The id this incident must carry, or null when a field it is derived from
     * is missing: the constructor then refuses that field by name.
     */
    private static String identity(
            IncidentType type, String serialNumber, String interfaceName, Instant startedAt) {
        if (type == null || serialNumber == null || startedAt == null) {
            return null;
        }
        return logicalKey(serialNumber, interfaceName) + ":" + type + ":"
                + startedAt.getEpochSecond();
    }

    /** The key ADR-0002 holds this incident's state machine under. */
    private static String logicalKey(String serialNumber, String interfaceName) {
        if (interfaceName == null) {
            return serialNumber;
        }
        return serialNumber + "|" + interfaceName;
    }

    /** How long the incident lasted, or null while it is still open. */
    private static Long elapsedSeconds(Instant startedAt, Instant resolvedAt) {
        if (startedAt == null || resolvedAt == null) {
            return null;
        }
        return Duration.between(startedAt, resolvedAt).toSeconds();
    }

    private static void refuseMismatchedInterface(IncidentType type, String interfaceName) {
        if (type == IncidentType.DEVICE_OUTAGE && interfaceName != null) {
            throw new IllegalArgumentException(
                    "A DEVICE_OUTAGE incident carries interface '" + interfaceName
                            + "': ADR-0002 declares interface null for a device incident, "
                            + "because the outage is the whole edge's, and a consumer "
                            + "would otherwise report one link as down. Pass null as the "
                            + "interface, or open a LINK_FAILURE for that link.");
        }
        if (type == IncidentType.LINK_FAILURE && interfaceName == null) {
            throw new IllegalArgumentException(
                    "A LINK_FAILURE incident carries no interface: ADR-0002 keys a link's "
                            + "state machine and incident on serialNumber|interface, so "
                            + "without it the incident names no link and its id collides "
                            + "with the device's. Pass the failed link's interface, or "
                            + "open a DEVICE_OUTAGE.");
        }
    }

    private static void refuseForeignIdentity(
            String incidentId,
            IncidentType type,
            String serialNumber,
            String interfaceName,
            Instant startedAt) {
        String derived = identity(type, serialNumber, interfaceName, startedAt);
        if (!derived.equals(incidentId)) {
            throw new IllegalArgumentException(
                    "An incident carries id '" + incidentId + "' where this incident's "
                            + "fields derive '" + derived + "': ADR-0002 requires the id "
                            + "to be the logical key, type and start second, so a replay "
                            + "gives the same id and consumers deduplicate on it. Build "
                            + "the incident with Incident.opened or Incident.resolved, "
                            + "which derive the id.");
        }
    }

    private static void refuseMismatchedEvent(
            IncidentEvent event, Instant openedAt, Instant resolvedAt, Long durationSeconds) {
        if (event == IncidentEvent.OPENED && (resolvedAt != null || durationSeconds != null)) {
            throw new IllegalArgumentException(
                    "An OPENED incident carries resolvedAt " + resolvedAt
                            + " and durationSeconds " + durationSeconds + ": ADR-0002 puts "
                            + "a resolution only on a RESOLVED record, and the published "
                            + "JSON omits both on OPENED. Use Incident.opened for the "
                            + "opening and Incident.resolved for the recovery.");
        }
        if (event == IncidentEvent.OPENED && openedAt == null) {
            throw new IllegalArgumentException(
                    "An OPENED incident carries no openedAt: ADR-0002 declares it as the "
                            + "observedAt of the reading or timer that opened the "
                            + "incident, which a consumer measures detection against. "
                            + "Pass that observedAt to Incident.opened.");
        }
        if (event == IncidentEvent.RESOLVED && openedAt != null) {
            throw new IllegalArgumentException(
                    "A RESOLVED incident carries openedAt " + openedAt + ": ADR-0002 puts "
                            + "openedAt only on the OPENED record, and the published JSON "
                            + "omits it on RESOLVED. Use Incident.resolved, which leaves "
                            + "it out.");
        }
        if (event == IncidentEvent.RESOLVED && resolvedAt == null) {
            throw new IllegalArgumentException(
                    "A RESOLVED incident carries no resolvedAt: ADR-0002 declares it as "
                            + "the observedAt of the reading or timer that resolved the "
                            + "incident, and durationSeconds is measured to it. Pass that "
                            + "observedAt to Incident.resolved.");
        }
    }

    private static void refuseWrongDuration(
            IncidentEvent event, Instant startedAt, Instant resolvedAt, Long durationSeconds) {
        if (event != IncidentEvent.RESOLVED) {
            return;
        }
        Long elapsed = elapsedSeconds(startedAt, resolvedAt);
        if (!elapsed.equals(durationSeconds)) {
            throw new IllegalArgumentException(
                    "A RESOLVED incident carries durationSeconds " + durationSeconds
                            + " where " + startedAt + " to " + resolvedAt + " lasted "
                            + elapsed + " seconds: ADR-0002 declares the duration as "
                            + "resolvedAt minus startedAt, and a consumer reports outage "
                            + "time from it. Use Incident.resolved, which measures it.");
        }
        if (elapsed < 0) {
            throw new IllegalArgumentException(
                    "A RESOLVED incident recovered at " + resolvedAt + ", before it "
                            + "started at " + startedAt + ": an incident is resolved by a "
                            + "reading no older than its down-since time, and ADR-0002 "
                            + "drops a reading older than the last one applied. Resolve "
                            + "with the observedAt of a reading at or after startedAt.");
        }
    }

    private static <T> T required(T value, String field) {
        if (value == null) {
            throw new IllegalArgumentException(
                    "An incident carries no '" + field + "': ADR-0002's incident contract "
                            + "declares it on every record on network-incidents, and a "
                            + "consumer keys, routes and deduplicates on these fields. "
                            + "Pass '" + field + "' to Incident.opened or "
                            + "Incident.resolved.");
        }
        return value;
    }
}
