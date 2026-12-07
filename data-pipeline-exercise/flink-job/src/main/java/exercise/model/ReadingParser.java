package exercise.model;

/**
 * Reads one {@code network-events} record into a {@link Reading}. It never
 * throws: a record it can't read comes back as {@link ParseResult.Failed}, so
 * one bad record can't stop the job.
 */
public final class ReadingParser {

    private ReadingParser() {
    }

    public static ParseResult parse(String json) {
        try {
            Reading reading = Json.MAPPER.readValue(json, Reading.class);
            if (reading == null) {
                return new ParseResult.Failed("record body is JSON null", json);
            }
            return new ParseResult.Parsed(reading);
        } catch (Exception e) {
            return new ParseResult.Failed(String.valueOf(e.getMessage()), json);
        }
    }
}
