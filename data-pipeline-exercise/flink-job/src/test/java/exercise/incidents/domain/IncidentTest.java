package exercise.incidents.domain;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class IncidentTest {

    @Test
    @DisplayName("The same incident built twice has the same id")
    void opened_SameKeyTypeAndStart_GivesSameIncidentId() {
        Instant start = Instant.parse("2026-12-04T09:52:00Z");
        Incident first = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1", start, Instant.parse("2026-12-04T10:03:00Z"),
                "{\"companyId\":\"C-NORTH\"}");
        Incident replayed = Incident.opened(
                IncidentType.LINK_FAILURE, "SIM-1-00010", "GE1", start, Instant.parse("2026-12-04T10:06:00Z"), null);

        assertEquals(
                List.of("SIM-1-00010|GE1:LINK_FAILURE:1796377920", "SIM-1-00010|GE1:LINK_FAILURE:1796377920"),
                List.of(first.incidentId(), replayed.incidentId()));
    }
}
