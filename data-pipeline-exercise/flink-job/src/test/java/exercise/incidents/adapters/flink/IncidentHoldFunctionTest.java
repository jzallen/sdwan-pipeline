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
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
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

    /** Feeds the checks, with a watermark after each one when {@code watermarkEachCheck}, then one at the end. */
    private static List<Incident> run(boolean watermarkEachCheck, List<Check> checks) throws Exception {
        try (var harness = harness()) {
            ReadingTimeWatermarks watermarks = new ReadingTimeWatermarks();
            long[] latest = {Long.MIN_VALUE};
            for (Check check : checks) {
                feed(harness, check);
                if (watermarkEachCheck) {
                    watermarks.onEvent(check, check.at().toEpochMilli(), new CollectingOutput(latest));
                    if (latest[0] != Long.MIN_VALUE) {
                        harness.processWatermark(latest[0]);
                    }
                }
            }
            harness.processWatermark(Long.MAX_VALUE);
            return harness.extractOutputValues();
        }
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

    @Test
    @DisplayName("A replay gives the same incidents wherever the watermarks fall")
    void processElement_SameChecksDifferentWatermarks_SameIncidents() throws Exception {
        // ADR-0003's restart example, as a link: down 10:00, unknown 10:11
        // (device offline), down 10:14, up 10:20, plus a device outage that
        // only the timer opens.
        List<Check> checks = List.of(
                link(Health.DOWN, "10:00"),
                device(Health.DOWN, "10:03"),
                link(Health.UNKNOWN, "10:11"),
                link(Health.DOWN, "10:14"),
                link(Health.UP, "10:20"));
        List<Incident> expected = List.of(
                Incident.opened(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY),
                Incident.resolved(IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:20"), COMPANY),
                deviceOpened("10:03", "10:08"));

        // Each key's incidents come out in the same order; how incidents of
        // different keys interleave follows the watermarks, so compare per key.
        assertEquals(byKey(expected), byKey(run(true, checks)));
        assertEquals(byKey(expected), byKey(run(false, checks)));
    }

    private static Map<String, List<Incident>> byKey(List<Incident> incidents) {
        return incidents.stream().collect(Collectors.groupingBy(
                incident -> incident.incidentId(), TreeMap::new, Collectors.toList()));
    }

    /** Remembers the latest watermark a generator emits. */
    private record CollectingOutput(long[] latest) implements org.apache.flink.api.common.eventtime.WatermarkOutput {

        @Override
        public void emitWatermark(org.apache.flink.api.common.eventtime.Watermark watermark) {
            latest[0] = watermark.getTimestamp();
        }

        @Override
        public void markIdle() {
        }

        @Override
        public void markActive() {
        }
    }
}
