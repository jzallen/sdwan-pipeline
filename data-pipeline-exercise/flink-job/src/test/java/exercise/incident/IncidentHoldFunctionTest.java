package exercise.incident;

import static org.junit.jupiter.api.Assertions.assertEquals;

import exercise.incident.Check.Health;
import exercise.model.DeviceStatus;
import exercise.model.EdgeState;
import exercise.model.Incident;
import exercise.model.IncidentType;
import exercise.model.Link;
import exercise.model.LinkStatus;
import exercise.model.Reading;
import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.Test;

/** Drives {@link IncidentHoldFunction} one check and one clock tick at a time. */
class IncidentHoldFunctionTest {

    private static final String COMPANY = "{\"companyId\":\"C-NORTH\"}";

    private static Instant at(String time) {
        return Instant.parse("2026-12-07T" + time + ":00Z");
    }

    private static Check device(Health health, String time) {
        return new Check("EDGE-1", null, health, at(time), COMPANY);
    }

    private static KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness(String now)
            throws Exception {
        KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness =
                new KeyedOneInputStreamOperatorTestHarness<>(
                        new KeyedProcessOperator<>(new IncidentHoldFunction()), Check::key, Types.STRING);
        // Any type Flink cannot describe would fall back to Kryo, which cannot
        // serialize the records this function keeps in state.
        harness.getExecutionConfig().disableGenericTypes();
        harness.open();
        harness.setProcessingTime(at(now).toEpochMilli());
        return harness;
    }

    private static void feed(
            KeyedOneInputStreamOperatorTestHarness<String, Check, Incident> harness, Check check)
            throws Exception {
        harness.processElement(check, check.at().toEpochMilli());
    }

    @Test
    void aDeviceThatStaysDownForFiveMinutesOpensAnIncidentWhenTheTimerFires() throws Exception {
        try (var harness = harness("10:00")) {
            feed(harness, device(Health.DOWN, "10:00"));

            harness.setProcessingTime(at("10:05").toEpochMilli());

            assertEquals(
                    List.of(Incident.opened(
                            IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:05"), COMPANY)),
                    harness.extractOutputValues());
        }
    }

    @Test
    void aHealthyReadingBeforeTheHoldExpiresDropsTheTimerWithoutAnIncident() throws Exception {
        try (var harness = harness("10:00")) {
            feed(harness, device(Health.DOWN, "10:00"));

            harness.setProcessingTime(at("10:03").toEpochMilli());
            feed(harness, device(Health.UP, "10:03"));

            assertEquals(0, harness.numProcessingTimeTimers());

            harness.setProcessingTime(at("10:06").toEpochMilli());
            assertEquals(List.of(), harness.extractOutputValues());
        }
    }

    @Test
    void aHealthyReadingAfterAnOpenIncidentResolvesIt() throws Exception {
        try (var harness = harness("10:00")) {
            feed(harness, device(Health.DOWN, "10:00"));
            harness.setProcessingTime(at("10:05").toEpochMilli());

            feed(harness, device(Health.UP, "10:09"));

            assertEquals(
                    List.of(
                            Incident.opened(
                                    IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:05"), COMPANY),
                            Incident.resolved(
                                    IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:09"), COMPANY)),
                    harness.extractOutputValues());
        }
    }

    @Test
    void repeatedDownReadingsWaitOnTheFirstTimerAndOpenOneIncident() throws Exception {
        try (var harness = harness("10:00")) {
            feed(harness, device(Health.DOWN, "10:00"));
            harness.setProcessingTime(at("10:02").toEpochMilli());
            feed(harness, device(Health.DOWN, "10:02"));
            harness.setProcessingTime(at("10:04").toEpochMilli());
            feed(harness, device(Health.DOWN, "10:04"));

            assertEquals(1, harness.numProcessingTimeTimers());

            harness.setProcessingTime(at("10:05").toEpochMilli());

            assertEquals(
                    List.of(Incident.opened(
                            IncidentType.DEVICE_OUTAGE, "EDGE-1", null, at("10:00"), at("10:05"), COMPANY)),
                    harness.extractOutputValues());
        }
    }

    @Test
    void aFailedLinkOfAConnectedDeviceOpensAfterItsOwnTenMinuteHold() throws Exception {
        Reading reading = new Reading(
                "EDGE-1", at("10:00"), EdgeState.CONNECTED, at("09:00"), DeviceStatus.HEALTHY,
                List.of(new Link("GE1", "DISCONNECTED", at("09:58"), LinkStatus.FAILED)), COMPANY);

        try (var harness = harness("10:00")) {
            for (Check check : Check.of(reading)) {
                feed(harness, check);
            }

            harness.setProcessingTime(at("10:05").toEpochMilli());
            assertEquals(List.of(), harness.extractOutputValues());

            harness.setProcessingTime(at("10:10").toEpochMilli());

            assertEquals(
                    List.of(Incident.opened(
                            IncidentType.LINK_FAILURE, "EDGE-1", "GE1", at("10:00"), at("10:10"), COMPANY)),
                    harness.extractOutputValues());
        }
    }
}
