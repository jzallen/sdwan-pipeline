package exercise.model;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * The one mapper that reads {@code network-events} and writes
 * {@code network-incidents}, so both topics are read and written by the same
 * configuration rather than by two that can drift apart.
 *
 * <p>It is built once and shared: a configured {@link ObjectMapper} is
 * thread-safe for reading and writing, and building one per record would cost
 * far more than the parse itself.
 *
 * <p>Three settings carry the contract:
 *
 * <ul>
 *   <li>{@link JavaTimeModule}, so the contract's ISO-8601 UTC times become
 *       {@link java.time.Instant}s.</li>
 *   <li>{@code FAIL_ON_UNKNOWN_PROPERTIES} off, because ADR-0001 allows new
 *       fields at any time: an unknown field is ignored, not a parse
 *       failure.</li>
 *   <li>{@code WRITE_DATES_AS_TIMESTAMPS} off, so an incident carries its
 *       times as ISO-8601 strings, as ADR-0002 declares, not as epoch
 *       numbers.</li>
 * </ul>
 */
final class Json {

    static final ObjectMapper MAPPER = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .build();

    private Json() {
    }
}
