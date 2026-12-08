package exercise.incidents.adapters.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Check.Health;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ChecksFromRecordsTest {

    @Test
    @DisplayName("An unreadable record yields no checks instead of stopping the job")
    void flatMap_UnreadableRecord_EmitsNoChecks() {
        List<Check> collected = collect("{\"serialNumber\":");

        assertEquals(List.of(), collected);
    }

    @Test
    @DisplayName("A readable record yields a check for the device and each link")
    void flatMap_ReadableRecord_EmitsDeviceCheckAndOneCheckPerLink() {
        List<Check> collected = collect("""
                {"serialNumber": "SIM-1-00021", "observedAt": "2026-09-01T00:10:00Z",
                 "edgeState": "CONNECTED", "deviceStatus": "HEALTHY",
                 "links": [{"interface": "GE1", "state": "DISCONNECTED", "linkStatus": "FAILED"}],
                 "company": {"companyId": "C-NORTH"}}
                """);

        assertEquals(
                List.of(
                        new Check("SIM-1-00021", null, Health.UP,
                                Instant.parse("2026-09-01T00:10:00Z"), "{\"companyId\":\"C-NORTH\"}"),
                        new Check("SIM-1-00021", "GE1", Health.DOWN,
                                Instant.parse("2026-09-01T00:10:00Z"), "{\"companyId\":\"C-NORTH\"}")),
                collected);
    }

    private static List<Check> collect(String record) {
        List<Check> collected = new ArrayList<>();
        new ChecksFromRecords().flatMap(record, new Collector<>() {
            @Override
            public void collect(Check check) {
                collected.add(check);
            }

            @Override
            public void close() {
            }
        });
        return collected;
    }
}
