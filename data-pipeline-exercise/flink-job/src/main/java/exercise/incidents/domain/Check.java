package exercise.incidents.domain;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

/**
 * What one reading says about the device, or about one of its links. A reading
 * becomes one check for the device and one per link, and each check is judged
 * on its own key by {@link IncidentRule}.
 *
 * <p>{@code interfaceName} is null for the device. {@code company} is the
 * reading's raw company JSON, or null.
 */
public record Check(String serialNumber, String interfaceName, Health health, Instant at, String company) {

    /** How long a device must stay offline before it is an incident. */
    public static final Duration DEVICE_HOLD = Duration.ofMinutes(5);

    /** How long a link must stay disconnected before it is an incident. */
    public static final Duration LINK_HOLD = Duration.ofMinutes(10);

    /**
     * What a check says: the thing is up or down, or this reading doesn't
     * judge it. {@link #UNKNOWN} is a link the reading can't judge.
     * {@link #NOT_MONITORED} is a device the vendor reports as not monitored,
     * which says nothing about whether it is up.
     */
    public enum Health {
        UP,
        DOWN,
        UNKNOWN,
        NOT_MONITORED
    }

    /**
     * Splits a reading into checks. A {@code NOT_MONITORED} device is
     * {@link Health#NOT_MONITORED}. While the device is not up it speaks for
     * its links, so every link is {@link Health#UNKNOWN}.
     */
    public static List<Check> of(Reading reading) {
        Health device = switch (reading.deviceStatus()) {
            case HEALTHY -> Health.UP;
            case OUTAGE -> Health.DOWN;
            case NOT_MONITORED -> Health.NOT_MONITORED;
        };
        List<Check> checks = new ArrayList<>();
        checks.add(new Check(reading.serialNumber(), null, device, reading.observedAt(), reading.company()));
        for (Link link : reading.links()) {
            Health health = device != Health.UP ? Health.UNKNOWN : switch (link.linkStatus()) {
                case HEALTHY -> Health.UP;
                case FAILED -> Health.DOWN;
                case UNKNOWN -> Health.UNKNOWN;
            };
            checks.add(new Check(
                    reading.serialNumber(), link.interfaceName(), health, reading.observedAt(), reading.company()));
        }
        return checks;
    }

    /** The timer key: the serial for the device, {@code serial|interface} for a link. */
    public String key() {
        return interfaceName == null ? serialNumber : serialNumber + "|" + interfaceName;
    }

    public IncidentType type() {
        return interfaceName == null ? IncidentType.DEVICE_OUTAGE : IncidentType.LINK_FAILURE;
    }

    /** How long this check's key must stay down before an incident opens. */
    public Duration hold() {
        return interfaceName == null ? DEVICE_HOLD : LINK_HOLD;
    }
}
