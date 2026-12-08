package exercise.incidents.adapters.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Check.Health;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ReadingTimeWatermarksTest {

    private static Instant at(String time) {
        return Instant.parse("2026-12-07T" + time + ":00Z");
    }

    private static final class Recorder implements WatermarkOutput {
        final List<Instant> watermarks = new ArrayList<>();

        @Override
        public void emitWatermark(Watermark watermark) {
            watermarks.add(Instant.ofEpochMilli(watermark.getTimestamp()));
        }

        @Override
        public void markIdle() {
        }

        @Override
        public void markActive() {
        }
    }

    @Test
    @DisplayName("After each check the watermark is the newest time seen minus four minutes, less Flink's 1 ms")
    void onEvent_NewerAndOlderChecks_EmitsNewestMinusAllowanceAfterEach() {
        ReadingTimeWatermarks generator = new ReadingTimeWatermarks();
        Recorder output = new Recorder();

        for (String time : List.of("10:00", "10:03", "10:01", "10:06")) {
            Check check = new Check("EDGE-1", null, Health.UP, at(time), null);
            generator.onEvent(check, check.at().toEpochMilli(), output);
        }

        assertEquals(
                List.of(at("09:56"), at("09:59"), at("09:59"), at("10:02")).stream()
                        .map(watermark -> watermark.minusMillis(1))
                        .toList(),
                output.watermarks);
    }
}
