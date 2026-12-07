package exercise.model;

/** What {@link ReadingParser} made of one record: a reading, or why there is none. */
public sealed interface ParseResult {

    record Parsed(Reading reading) implements ParseResult {
    }

    record Failed(String reason, String raw) implements ParseResult {
    }
}
