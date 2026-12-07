package exercise.incident;

import java.io.Serializable;
import java.time.Instant;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * The whole keyed state of one edge: its device hold and one hold per link
 * interface. The Flink function keeps {@link #device} in {@code ValueState} and
 * {@link #links} in {@code MapState} under the same serial, so link rules can
 * see device state.
 *
 * <p>This record is how the machine is handed that state and hands it back. It
 * must not be stored as one value per edge: {@link #device} and each entry of
 * {@link #links} are read and written on their own, so an edge with many
 * interfaces does not rewrite every hold to change one.
 *
 * <p>An interface absent from {@link #links} is healthy. The map is copied on
 * the way in and keeps the order its interfaces were first seen, which is the
 * order a reading lists them, so the timer reports links in that same order.
 */
public record IncidentState(DeviceState device, Map<String, Hold> links) implements Serializable {

    public IncidentState {
        Objects.requireNonNull(device, "device");
        links = links == null
                ? Map.of()
                : Collections.unmodifiableMap(new LinkedHashMap<>(links));
    }

    /** The state of an edge before its first reading. */
    public static IncidentState initial(String serialNumber) {
        return new IncidentState(DeviceState.unseen(serialNumber), Map.of());
    }

    /**
     * The soonest deadline a timer must wake for, over every pending hold of
     * the device and its links, or empty when nothing is pending.
     */
    public Optional<Instant> earliestDeadline() {
        Stream<Hold> holds = Stream.concat(
                device.hold() == null ? Stream.empty() : Stream.of(device.hold()),
                links.values().stream());
        return holds.filter(Hold::isPending).map(Hold::deadline).min(Comparator.naturalOrder());
    }
}
