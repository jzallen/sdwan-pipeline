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
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.DisplayName;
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
    @DisplayName("A device that stays down for five minutes opens an incident when the timer fires")
    void onTimer_DeviceDownForFiveMinutes_EmitsDeviceOutageOpened() throws Exception {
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
    @DisplayName("A healthy reading before the hold expires drops the timer without an incident")
    void processElement_HealthyBeforeHoldExpires_DeletesTimerAndEmitsNothing() throws Exception {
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
    @DisplayName("A healthy reading after an open incident resolves it")
    void processElement_HealthyWhileIncidentOpen_EmitsResolved() throws Exception {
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
    @DisplayName("Repeated down readings wait on the first timer and open one incident")
    void processElement_RepeatedDownChecks_KeepsOneTimerAndOpensOnce() throws Exception {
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
    @DisplayName("A failed link of a connected device opens after its own ten-minute hold")
    void onTimer_LinkDownForTenMinutesOnConnectedDevice_EmitsLinkFailureOpened() throws Exception {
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
