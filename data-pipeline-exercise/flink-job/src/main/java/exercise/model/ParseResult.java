package exercise.model;

import java.io.Serializable;

/**
 * What {@link ReadingParser} made of one {@code network-events} record: either
 * a {@link Reading}, or a refusal naming why the record is not one.
 *
 * <p>A record the parser cannot read is data, not a programming error: a
 * malformed record must not take the job down, and must not be silently
 * dropped either. So the outcome is in the return type, and the caller has to
 * decide what to do with a {@link Failed} (ADR-0002 counts dropped readings in
 * a metric).
 */
public sealed interface ParseResult extends Serializable {

    /** A record that holds a reading of the ADR-0001 contract. */
    record Parsed(Reading reading) implements ParseResult {
    }

    /**
     * A record that holds no reading.
     *
     * @param reason what is wrong with the record, for a log or a metric
     * @param raw    the record as it arrived, so the refusal can be inspected
     */
    record Failed(String reason, String raw) implements ParseResult {
    }
}
