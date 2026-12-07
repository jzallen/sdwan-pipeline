package exercise.model;

/**
 * The fields of the {@code network-events} record contract a reading cannot be
 * built without (ADR-0001, "Record contract on {@code network-events}").
 *
 * <p>A record that omits one of them is not a reading, so the types of this
 * package refuse it in their constructor rather than carry a hole. {@link
 * ReadingParser} turns that refusal into a {@link ParseResult.Failed} instead
 * of letting it escape.
 */
final class RecordContract {

    private RecordContract() {
    }

    /**
     * {@code value} itself, or a refusal naming the missing field.
     *
     * @param value the value read from the record, null when the record omits it
     * @param field the contract's key, as it is spelled in the JSON
     * @param part  what could not be built, for example "a network-events reading"
     */
    static <T> T required(T value, String field, String part) {
        if (value == null) {
            throw new IllegalArgumentException(
                    "A network-events record has no '" + field + "', so " + part
                            + " cannot be built: ADR-0001's record contract declares "
                            + "'" + field + "' on every record, and the hold timers of "
                            + "ADR-0002 read it. Publish '" + field + "' on every record "
                            + "(see dagster/sdwan_orchestration/network_events/"
                            + "enrichment.py), or raise a new schemaVersion if the "
                            + "contract no longer carries it.");
        }
        return value;
    }
}
