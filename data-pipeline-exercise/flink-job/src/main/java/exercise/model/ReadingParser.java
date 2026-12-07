package exercise.model;

import com.fasterxml.jackson.core.JacksonException;

/**
 * Reads one {@code network-events} record into a {@link Reading}.
 *
 * <p>This is the job's inbound boundary: it answers with a {@link ParseResult}
 * and throws nothing, so one unreadable record cannot fail an operator that is
 * holding the state of every other edge.
 *
 * <p>A record is refused when its JSON is malformed, when a field has the
 * wrong type, when a state is not one the contract declares, or when it omits
 * {@code serialNumber}, {@code observedAt}, {@code edgeState} or {@code
 * deviceStatus}. A field the contract does not mention is ignored, because
 * ADR-0001 allows new fields at any time. A missing {@code edgeStateTime} or
 * {@code links[].lastActive} is read as null, not refused: ADR-0002 falls back
 * to the first bad reading's {@code observedAt}.
 */
public final class ReadingParser {

    private static final String COULD_NOT_READ =
            "A network-events record could not be read as a reading: ";

    private static final String REMEDY =
            " No incident is opened from it. Publish the ADR-0001 record contract "
                    + "(dagster/sdwan_orchestration/network_events/enrichment.py), or "
                    + "raise schemaVersion and extend exercise.model.Reading if the "
                    + "contract changed.";

    private ReadingParser() {
    }

    /** What the given record body holds: a reading, or why it holds none. */
    public static ParseResult parse(String json) {
        if (json == null) {
            return new ParseResult.Failed(
                    COULD_NOT_READ + "the record has no body." + REMEDY, "");
        }
        try {
            Reading reading = Json.MAPPER.readValue(json, Reading.class);
            if (reading == null) {
                return new ParseResult.Failed(
                        COULD_NOT_READ + "the record body is JSON null." + REMEDY, json);
            }
            return new ParseResult.Parsed(reading);
        } catch (JacksonException | IllegalArgumentException refused) {
            return new ParseResult.Failed(
                    COULD_NOT_READ + refused.getMessage() + REMEDY, json);
        }
    }
}
