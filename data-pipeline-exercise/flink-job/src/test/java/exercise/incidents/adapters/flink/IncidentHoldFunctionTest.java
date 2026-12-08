package exercise.incidents.adapters.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Check.Health;
import exercise.incidents.domain.DeviceStatus;
import exercise.incidents.domain.EdgeState;
import exercise.incidents.domain.Incident;
import exercise.incidents.domain.IncidentType;
import exercise.incidents.domain.Link;
import exercise.incidents.domain.LinkStatus;
import exercise.incidents.domain.Reading;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Drives {@link IncidentHoldFunction} one check and one watermark at a time. */
class IncidentHoldFunctionTest {

    private static final String COMPANY = "{\"companyId\":\"C-NORTH\"}";

    private static Instant at(String time) {
        return Instant.parse("2026-12-07T" + time + ":00Z");
    }

    private static Check device(Health health, String time) {
        return new Check("EDGE-1", null, health, at(time), COMPANY);
    }

    private static Check link(Health health, String time) {
        return new Check("EDGE-1", "GE1", health, at(time), COMPANY);
    }

    private static Incident deviceOpened(String startedAt, String openedAt) {
        return Incident.opened(IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at(startedAt), at(openedAt), COMPANY);
    }

    private static Incident deviceResolved(String startedAt, String resolvedAt) {
        return Incident.resolved(IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at(startedAt), at(resolvedAt), COMPANY);
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness() throws Exception {
        KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new IncidentHoldFunction()), Check::key, Types.STRING);
        // Any type Flink cannot describe would fall back to Kryo, which cannot
        // serialize the records this function keeps in state.
        harness.getExecutionConfig().disableGenericTypes();
        harness.open();
        return harness;
    }

    private static void feed(KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness, Check check)
            throws Exception {
        harness.processElement(check, check.at().toEpochMilli());
    }

    private static void watermark(KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness, String time)
            throws Exception {
        harness.processWatermark(at(time).toEpochMilli());
    }

    /**
     * Feeds each step in order, a {@link Check} or a watermark ({@link Instant}),
     * then a final watermark that fires any timer left, and returns the incidents.
     */
    private static List<Incident> run(List<?> steps) throws Exception {
        try (var harness = harness()) {
            for (Object step : steps) {
                if (step instanceof Check check) {
                    feed(harness, check);
                } else {
                    harness.processWatermark(((Instant) step).toEpochMilli());
                }
            }
            harness.processWatermark(Long.MAX_VALUE);
            return harness.extractOutputValues();
        }
    }

    /** The checks with the watermark {@link ReadingTimeWatermarks} emits after each one, as the job sees them. */
    private static List<Object> withJobWatermarks(List<Check> checks) {
        ReadingTimeWatermarks generator = new ReadingTimeWatermarks();
        List<Object> steps = new ArrayList<>();
        for (Check check : checks) {
            steps.add(check);
            generator.onEvent(check, check.at().toEpochMilli(), new WatermarkOutput() {
                @Override
                public void emitWatermark(Watermark watermark) {
                    steps.add(Instant.ofEpochMilli(watermark.getTimestamp()));
                }

                @Override
                public void markIdle() {
                }

                @Override
                public void markActive() {
                }
            });
        }
        return steps;
    }

    @Test
    @DisplayName("A device that stays down opens an incident at its deadline when the watermark passes it")
    void onTimer_DeviceDownPastDeadline_EmitsOpenedAtDeadline() throws Exception {
        try (var harness = harness()) {
            feed(harness, device(Health.DOWN, "10:00"));
            watermark(harness, "10:04");
            assertEquals(List.of(), harness.extractOutputValues());

            watermark(harness, "10:09");

            assertEquals(List.of(deviceOpened("10:00", "10:05")), harness.extractOutputValues());
        }
    }

    @Test
    @DisplayName("A healthy reading before the deadline drops the timer without an incident")
    void processElement_HealthyBeforeDeadline_DeletesTimerAndEmitsNothing() throws Exception {
        try (var harness = harness()) {
            feed(harness, device(Health.DOWN, "10:00"));
            feed(harness, device(Health.UP, "10:03"));

            assertEquals(0, harness.numEventTimeTimers());

            watermark(harness, "10:10");
            assertEquals(List.of(), harness.extractOutputValues());
        }
    }

    @Test
    @DisplayName("A healthy reading past the deadline opens and resolves, even before the watermark gets there")
    void processElement_HealthyPastDeadlineBeforeWatermark_EmitsOpenedThenResolved() throws Exception {
        try (var harness = harness()) {
            feed(harness, device(Health.DOWN, "10:00"));
            feed(harness, device(Health.DOWN, "10:03"));
            watermark(harness, "10:02");
            feed(harness, device(Health.UP, "10:06"));

            assertEquals(
                    List.of(deviceOpened("10:00", "10:05"), deviceResolved("10:00", "10:06")),
                    harness.extractOutputValues());
            assertEquals(0, harness.numEventTimeTimers());
        }
    }

    @Test
    @DisplayName("A down reading older than a healthy one starts nothing")
    void processElement_DownOlderThanHealthy_IsDropped() throws Exception {
        try (var harness = harness()) {
            feed(harness, device(Health.UP, "10:03"));
            feed(harness, device(Health.DOWN, "10:00"));

            assertEquals(0, harness.numEventTimeTimers());
            watermark(harness, "10:20");
            assertEquals(List.of(), harness.extractOutputValues());
        }
    }

    @Test
    @DisplayName("Repeated down readings wait on the first timer and open one incident")
    void processElement_RepeatedDownChecks_KeepsOneTimerAndOpensOnce() throws Exception {
        try (var harness = harness()) {
            feed(harness, device(Health.DOWN, "10:00"));
            feed(harness, device(Health.DOWN, "10:02"));
            feed(harness, device(Health.DOWN, "10:04"));

            assertEquals(1, harness.numEventTimeTimers());

            watermark(harness, "10:05");

            assertEquals(List.of(deviceOpened("10:00", "10:05")), harness.extractOutputValues());
        }
    }

    @Test
    @DisplayName("A failed link of a connected device opens after its own ten-minute hold")
    void onTimer_LinkDownForTenMinutesOnConnectedDevice_EmitsLinkFailureOpened() throws Exception {
        Reading reading = new Reading(
                "EDGE-1", at("10:00"), EdgeState.CONNECTED, at("09:00"), DeviceStatus.HEALTHY,
                List.of(new Link("GE1", "DISCONNECTED", at("09:58"), LinkStatus.FAILED)), COMPANY);

        try (var harness = harness()) {
            for (Check check : Check.of(reading)) {
                feed(harness, check);
            }

            watermark(harness, "10:05");
            assertEquals(List.of(), harness.extractOutputValues());

            watermark(harness, "10:10");

            assertEquals(
                    List.of(Incident.opened(
                            IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY)),
                    harness.extractOutputValues());
        }
    }

    /**
     * A link's unknown reading, sent while its device is offline, drops a
     * pending hold but keeps an open incident. So if it arrives after the
     * deadline, the outcome must not depend on whether the hold timer fired
     * first. Otherwise a live run and a replay would split one outage into two
     * incident IDs.
     *
     * <p>The link is down at 10:00 (deadline 10:10), unknown at 10:11, down
     * again at 10:14 and up at 10:20. Run three ways:
     *
     * <ul>
     *   <li><b>Timer first</b>, as live when other readings have moved the
     *       watermark past 10:10: the timer opens the incident, and the unknown
     *       reading keeps it open.</li>
     *   <li><b>Reading first</b>, as in a fast replay: the unknown reading is
     *       past the deadline, so it opens the incident before it is applied,
     *       instead of dropping the hold.</li>
     *   <li><b>Job watermarks</b>, as {@link ReadingTimeWatermarks} emits them,
     *       which is reading first.</li>
     * </ul>
     *
     * <p>Each gives one incident from 10:00. Had the hold been dropped, the
     * 10:14 reading would start a second one.
     */
    @Test
    @DisplayName("A link's unknown reading past the deadline gives the same incident whether or not the timer fired first")
    void processElement_LinkUnknownPastDeadline_SameIncidentWhetherTimerOrReadingFirst() throws Exception {
        Check down = link(Health.DOWN, "10:00");
        Check unknown = link(Health.UNKNOWN, "10:11");
        Check downAgain = link(Health.DOWN, "10:14");
        Check up = link(Health.UP, "10:20");
        List<Incident> expected = List.of(
                Incident.opened(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY),
                Incident.resolved(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:20"), COMPANY));

        assertEquals(expected, run(List.of(down, at("10:10"), unknown, downAgain, up)), "timer first");
        assertEquals(expected, run(List.of(down, unknown, downAgain, up)), "reading first");
        assertEquals(expected, run(withJobWatermarks(List.of(down, unknown, downAgain, up))), "job watermarks");
    }
}
