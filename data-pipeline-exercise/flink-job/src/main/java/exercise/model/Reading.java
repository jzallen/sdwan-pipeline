package exercise.model;

import java.io.Serializable;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.typeinfo.TypeInfo;

/**
 * One edge's full state at one poll, as one {@code network-events} record
 * carries it (ADR-0001, "Record contract on {@code network-events}").
 *
 * <p>The device and its links travel together, so a consumer sees them in the
 * same reading. {@code observedAt} is the vendor's snapshot time, which
 * ADR-0002 uses as the record's event time.
 *
 * <p>A reading cannot be built without {@code serialNumber}, {@code
 * observedAt}, {@code edgeState} and {@code deviceStatus}: without them there
 * is nothing to key, to order or to judge. The remaining fields may be absent,
 * and absent is null, not {@link java.util.Optional} (a reading is held in
 * Flink state, and {@code Optional} is not serializable):
 *
 * <ul>
 *   <li>{@code edgeStateTime} is null when the vendor reports no state-change
 *       time; ADR-0002 then falls back to the first bad reading's {@code
 *       observedAt}.</li>
 *   <li>{@code company} is null when the serial matched no inventory row, and
 *       {@code inventoryMatched} is then false.</li>
 * </ul>
 *
 * <p>{@code links} is never null: a record without links, like a
 * {@code NEVER_ACTIVATED} device, has no links rather than unknown links. The
 * list is an immutable copy, so a reading in state cannot be changed behind the
 * state machine's back. {@link ReadingTypeInfoFactory} lets Flink serialize
 * that list without falling back to Kryo.
 */
@TypeInfo(ReadingTypeInfoFactory.class)
public record Reading(
        int schemaVersion,
        String serialNumber,
        String host,
        Instant observedAt,
        EdgeState edgeState,
        Instant edgeStateTime,
        DeviceStatus deviceStatus,
        List<Link> links,
        boolean inventoryMatched,
        Company company,
        String runId) implements Serializable {

    private static final String PART = "a network-events reading";

    public Reading {
        RecordContract.required(serialNumber, "serialNumber", PART);
        RecordContract.required(observedAt, "observedAt", PART);
        RecordContract.required(edgeState, "edgeState", PART);
        RecordContract.required(deviceStatus, "deviceStatus", PART);
        links = links == null ? List.of() : List.copyOf(links);
    }
}
