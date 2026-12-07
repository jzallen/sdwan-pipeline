package exercise.incident;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

class NetworkEventChecksTest {

    @Test
    void anUnreadableRecordYieldsNoChecksInsteadOfStoppingTheJob() {
        List<Check> collected = collect("{\"serialNumber\":");

        assertEquals(List.of(), collected);
    }

    private static List<Check> collect(String record) {
        List<Check> collected = new ArrayList<>();
        new NetworkEventChecks().flatMap(record, new Collector<>() {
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
