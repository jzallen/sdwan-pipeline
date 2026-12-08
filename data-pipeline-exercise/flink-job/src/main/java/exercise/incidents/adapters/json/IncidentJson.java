package exercise.incidents.adapters.json;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.fasterxml.jackson.annotation.JsonRawValue;
import exercise.incidents.domain.Incident;
import exercise.incidents.domain.IncidentEvent;
import exercise.incidents.domain.IncidentType;
import java.time.Instant;

/** The {@code network-incidents} record body. */
@JsonPropertyOrder({
        "incidentId", "event", "type", "serialNumber", "interface",
        "startedAt", "openedAt", "resolvedAt", "durationSeconds", "company"})
record IncidentJson(
        String incidentId,
        IncidentEvent event,
        IncidentType type,
        String serialNumber,
        @JsonProperty("interface") String interfaceName,
        Instant startedAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) Instant openedAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) Instant resolvedAt,
        @JsonInclude(JsonInclude.Include.NON_NULL) Long durationSeconds,
        @JsonRawValue String company) {

    static IncidentJson from(Incident incident) {
        return new IncidentJson(
                incident.incidentId(), incident.event(), incident.type(), incident.serialNumber(),
                incident.interfaceName(), incident.startedAt(), incident.openedAt(),
                incident.resolvedAt(), incident.durationSeconds(), incident.company());
    }
}
