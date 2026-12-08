package exercise.incidents.adapters.json;

import com.fasterxml.jackson.core.JsonProcessingException;
import exercise.incidents.domain.Incident;
import java.io.UncheckedIOException;

/** Writes an incident as the JSON body of a {@code network-incidents} record. */
public final class IncidentEncoder {

    private IncidentEncoder() {
    }

    public static String encode(Incident incident) {
        try {
            return Json.MAPPER.writeValueAsString(IncidentJson.from(incident));
        } catch (JsonProcessingException e) {
            throw new UncheckedIOException(e);
        }
    }
}
