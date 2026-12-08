package exercise.incidents.adapters.json;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import exercise.incidents.domain.DeviceStatus;
import exercise.incidents.domain.Link;
import exercise.incidents.domain.LinkStatus;
import exercise.incidents.domain.Reading;
import java.time.Instant;
import java.util.List;

/**
 * The fields of a {@code network-events} record that the job reads. Every
 * other field is ignored, including the vendor's raw states
 * ({@code edgeState}, {@code links[].state}) and its down-since times
 * ({@code edgeStateTime}, {@code links[].lastActive}), which no incident rule
 * uses. {@code company} is kept as raw JSON.
 */
record NetworkEventJson(
        String serialNumber,
        Instant observedAt,
        DeviceStatus deviceStatus,
        List<LinkJson> links,
        @JsonDeserialize(using = Json.Raw.class) String company) {

    record LinkJson(@JsonProperty("interface") String interfaceName, LinkStatus linkStatus) {

        Link toDomain() {
            return new Link(interfaceName, linkStatus);
        }
    }

    Reading toDomain() {
        List<Link> domainLinks = links == null ? List.of() : links.stream().map(LinkJson::toDomain).toList();
        return new Reading(serialNumber, observedAt, deviceStatus, domainLinks, company);
    }
}
