package exercise.model;

import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.io.Serializable;

/**
 * The company and site behind a matched serial number, as the {@code company}
 * object of a {@code network-events} record carries it (ADR-0001).
 *
 * <p>These nine fields are the whole object: a consumer routes and reports on a
 * device with them. They stay together as one value, because a reading either
 * matched an inventory row or it did not.
 *
 * <p>{@code managementStatus} stays a String. Its values ({@code Managed},
 * {@code Managed - Priority}, {@code Unmanaged}) are inventory data a consumer
 * filters on, not a state this pipeline derives rules from: ADR-0002 opens
 * incidents for {@code Unmanaged} devices too.
 *
 * <p>Any field may be null, because the publisher copies the inventory row as
 * it is.
 */
@JsonPropertyOrder({
        "companyId",
        "companyName",
        "siteId",
        "siteName",
        "city",
        "region",
        "utcOffsetHours",
        "managementStatus",
        "serviceTier"})
public record Company(
        String companyId,
        String companyName,
        String siteId,
        String siteName,
        String city,
        String region,
        Integer utcOffsetHours,
        String managementStatus,
        String serviceTier) implements Serializable {
}
