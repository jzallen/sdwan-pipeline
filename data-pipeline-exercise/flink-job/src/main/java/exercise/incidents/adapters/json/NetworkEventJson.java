package exercise.incidents.adapters.json;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import exercise.incidents.domain.DeviceStatus;
import exercise.incidents.domain.EdgeState;
import exercise.incidents.domain.Link;
import exercise.incidents.domain.LinkStatus;
import exercise.incidents.domain.Reading;
import java.time.Instant;
import java.util.List;

/**
 * The fields of a {@code network-events} record that the job reads. Other
 * fields are ignored. {@code company} is kept as raw JSON.
 */
record NetworkEventJson(
        String serialNumber,
        Instant observedAt,
        EdgeState edgeState,
        Instant edgeStateTime,
        DeviceStatus deviceStatus,
        List<LinkJson> links,
        @JsonDeserialize(using = Json.Raw.class) String company) {

    record LinkJson(
            @JsonProperty("interface") String interfaceName,
            String state,
            Instant lastActive,
            LinkStatus linkStatus) {

        Link toDomain() {
            return new Link(interfaceName, state, lastActive, linkStatus);
        }
    }

    Reading toDomain() {
        List<Link> domainLinks = links == null ? List.of() : links.stream().map(LinkJson::toDomain).toList();
        return new Reading(serialNumber, observedAt, edgeState, edgeStateTime, deviceStatus, domainLinks, company);
    }
}
