package exercise.incidents.adapters.json;

/**
 * Reads one {@code network-events} record into a domain reading. It never
 * throws: a record it can't read comes back as {@link ParseResult.Failed}, so
 * one bad record can't stop the job.
 */
public final class ReadingDecoder {

    private ReadingDecoder() {
    }

    public static ParseResult decode(String json) {
        try {
            NetworkEventJson event = Json.MAPPER.readValue(json, NetworkEventJson.class);
            if (event == null) {
                return new ParseResult.Failed("record body is JSON null", json);
            }
            return new ParseResult.Parsed(event.toDomain());
        } catch (Exception e) {
            return new ParseResult.Failed(String.valueOf(e.getMessage()), json);
        }
    }
}
