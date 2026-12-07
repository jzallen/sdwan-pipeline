package exercise.incident;

import static exercise.incident.Readings.at;
import static exercise.incident.Readings.disconnected;
import static exercise.incident.Readings.disconnectedSinceUnknown;
import static exercise.incident.Readings.disconnectedWhileOffline;
import static exercise.incident.Readings.holds;
import static exercise.incident.Readings.stable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import exercise.model.Incident;
import exercise.model.IncidentType;
import exercise.model.Reading;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * The scenarios of {@code docs/features/network_incidents.feature}, one test
 * per scenario, grouped by the rule it belongs to. Each test asserts the state
 * the edge ends in and every incident the scenario reported.
 */
class IncidentStateMachineTest {

    private static final String EDGE_1 = "EDGE-1";

    private static final String NORTHWIND = """
            {"companyName":"Northwind Clinics","siteId":"SITE-1001",\
            "managementStatus":"Managed - Priority"}""";

    private static final String PINE_RIDGE = """
            {"companyName":"Pine Ridge Logistics","siteId":"SITE-2002",\
            "managementStatus":"Unmanaged"}""";

    private Readings readings = Readings.forDevice(EDGE_1);

    /** Background: device "EDGE-1" with links "GE1" and "GE2" is healthy. */
    private IncidentState state = IncidentStateMachine.apply(
            IncidentState.initial(EDGE_1),
            readings.connected(
                    at("09:59"), at("09:00"),
                    stable("GE1", at("09:59")), stable("GE2", at("09:59")))).state();

    private final List<Incident> reported = new ArrayList<>();

    @Nested
    class ADeviceOutageNeedsFiveMinutes {

        @Test
        void aShortDeviceOutageRaisesNoIncident() {
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.connected(at("10:05"), at("10:03")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:05"), null, null, at("10:03")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
            assertEquals(List.of(), reported);
        }

        @Test
        void aLastingDeviceOutageOpensAnIncident() {
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.offline(at("10:05"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:05"), null, open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(deviceOpened("10:00", "10:05")), false),
                    outcome);
        }

        @Test
        void theHoldIsMeasuredFromWhenTheDeviceWentDownNotFromWhenItWasFirstSeenDown() {
            Outcome beforeTheHoldRan = reading(readings.offline(at("10:04"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:04"), null,
                                            pending("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(), false),
                    beforeTheHoldRan);

            Outcome outcome = reading(readings.offline(at("10:07"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:07"), null, open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(deviceOpened("10:00", "10:07")), false),
                    outcome);
        }

        @ParameterizedTest
        @CsvSource({
                "10:00, 10:03, 10:06, offline,   10:00, 10:09, 10:06, 10:09",
                "10:01, 10:04, 10:07, offline,   10:00, 10:10, 10:07, 10:10",
                "10:02, 10:05, 10:08, connected, 10:08, 10:11, 10:05, 10:08"})
        void anEightMinuteDeviceOutageOpensAnIncidentWheneverTheReadingsHappenToFall(
                String first, String second, String third, String thirdState, String thirdSince,
                String fourth, String openedAt, String resolvedAt) {
            reading(readings.offline(at(first), at("10:00")));
            reading(readings.offline(at(second), at("10:00")));
            reading(thirdState.equals("offline")
                    ? readings.offline(at(third), at(thirdSince))
                    : readings.connected(at(third), at(thirdSince)));

            Outcome outcome = reading(readings.connected(at(fourth), at("10:08")));

            assertEquals(
                    new IncidentState(
                            new DeviceState(EDGE_1, at(fourth), null, null, at("10:08")), Map.of()),
                    outcome.state());
            assertEquals(
                    List.of(
                            deviceOpened("10:00", openedAt),
                            deviceResolved("10:00", resolvedAt)),
                    reported);
        }

        @Test
        void anOutageThatOutlastedTheHoldIsStillReportedWhenItsRecoveryIsTheFirstNewsOfIt() {
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.connected(at("10:08"), at("10:07")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:08"), null, null, at("10:07")),
                                    Map.of()),
                            List.of(
                                    deviceOpened("10:00", "10:08"),
                                    deviceResolved("10:00", "10:08")),
                            false),
                    outcome);
        }

        @Test
        void aDeviceThatStopsReportingWhileOfflineStillGetsAnIncident() {
            reading(readings.offline(at("10:02"), at("10:00")));
            assertEquals(Optional.of(at("10:05")), state.earliestDeadline());

            Outcome outcome = timerAt(at("10:10"));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:02"), null, open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(deviceOpened("10:00", "10:10")), false),
                    outcome);
            assertEquals(Optional.empty(), outcome.state().earliestDeadline());
        }

        @Test
        void aPermanentOutageOpensOnTheFirstReading() {
            Instant downSince = Instant.parse("2026-09-01T00:00:00Z");

            Outcome outcome = reading(readings.offline(at("10:06"), downSince));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:06"), null,
                                            new Hold(
                                                    Phase.OPEN, downSince,
                                                    Instant.parse("2026-09-01T00:05:00Z")),
                                            at("09:00")),
                                    Map.of()),
                            List.of(Incident.opened(
                                    IncidentType.DEVICE_OUTAGE, EDGE_1, null,
                                    downSince, at("10:06"), null)),
                            false),
                    outcome);
        }

        @Test
        void anOfflineReadingWithNoDownSinceTimeIsHeldFromItsOwnTime() {
            Outcome outcome = reading(readings.offline(at("10:06"), null));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:06"), null,
                                            pending("10:06", "10:11"), at("09:00")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
        }
    }

    @Nested
    class ALinkFailureNeedsTenMinutes {

        @Test
        void aShortLinkFailureRaisesNoIncident() {
            reading(readings.connected(at("10:03"), at("09:00"), disconnected("GE1", at("10:00"))));

            Outcome outcome = reading(
                    readings.connected(at("10:06"), at("09:00"), stable("GE1", at("10:06"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:06"), null, null, at("09:00")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
            assertEquals(List.of(), reported);
        }

        @Test
        void aLastingLinkFailureOpensAnIncident() {
            reading(readings.connected(at("10:03"), at("09:00"), disconnected("GE1", at("10:00"))));

            Outcome beforeTheHoldRan = reading(
                    readings.connected(at("10:09"), at("09:00"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:09"), null, null, at("09:00")),
                                    Map.of("GE1", pending("10:00", "10:10"))),
                            List.of(), false),
                    beforeTheHoldRan);

            Outcome outcome = reading(
                    readings.connected(at("10:12"), at("09:00"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:12"), null, null, at("09:00")),
                                    Map.of("GE1", open("10:00", "10:10"))),
                            List.of(linkOpened("GE1", "10:00", "10:12")), false),
                    outcome);
        }

        @Test
        void aLinkFailureIsNotADeviceOutage() {
            Outcome outcome = reading(
                    readings.connected(at("10:12"), at("09:00"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:12"), null, null, at("09:00")),
                                    Map.of("GE1", open("10:00", "10:10"))),
                            List.of(linkOpened("GE1", "10:00", "10:12")), false),
                    outcome);
        }

        @Test
        void eachLinkIsJudgedOnItsOwn() {
            Outcome outcome = reading(readings.connected(
                    at("10:12"), at("09:00"),
                    disconnected("GE1", at("10:00")), stable("GE2", at("10:12"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:12"), null, null, at("09:00")),
                                    Map.of("GE1", open("10:00", "10:10"))),
                            List.of(linkOpened("GE1", "10:00", "10:12")), false),
                    outcome);
        }

        @Test
        void aLinkSeenStableAfterItsDeadlineIsStillCancelledSilently() {
            reading(readings.connected(at("10:03"), at("09:00"), disconnected("GE1", at("10:00"))));

            Outcome outcome = reading(
                    readings.connected(at("10:12"), at("09:00"), stable("GE1", at("10:12"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:12"), null, null, at("09:00")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
            assertEquals(List.of(), reported);
        }

        @Test
        void aFailedLinkWithNoLastActiveIsHeldFromTheReadingItself() {
            Outcome outcome = reading(readings.connected(
                    at("10:03"), at("09:00"), disconnectedSinceUnknown("GE1")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:03"), null, null, at("09:00")),
                                    Map.of("GE1", pending("10:03", "10:13"))),
                            List.of(), false),
                    outcome);
        }

        @Test
        void aLinkOfUnknownStatusLeavesItsHoldUntouched() {
            reading(readings.connected(at("10:03"), at("09:00"), disconnected("GE1", at("10:00"))));

            Outcome outcome = reading(readings.connected(
                    at("10:12"), at("09:00"), disconnectedWhileOffline("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:12"), null, null, at("09:00")),
                                    Map.of("GE1", pending("10:00", "10:10"))),
                            List.of(), false),
                    outcome);
        }
    }

    @Nested
    class RepeatedBadReadingsChangeNothing {

        @Test
        void furtherOfflineReadingsDoNotRestartTheHold() {
            reading(readings.offline(at("10:01"), at("10:00")));
            reading(readings.offline(at("10:04"), at("10:00")));

            Outcome outcome = reading(readings.offline(at("10:07"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:07"), null, open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(deviceOpened("10:00", "10:07")), false),
                    outcome);
            assertEquals(List.of(deviceOpened("10:00", "10:07")), reported);
        }

        @Test
        void anOpenIncidentIsNotReportedAgain() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:05"), null, open("10:00", "10:05"), null),
                    Map.of());

            Outcome outcome = reading(readings.offline(at("10:08"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:08"), null, open("10:00", "10:05"), null),
                                    Map.of()),
                            List.of(), false),
                    outcome);
        }
    }

    @Nested
    class AHealthyReadingIsOnlyNewsWhenItEndsAnIncident {

        @Test
        void aHealthyReadingForAHealthyDeviceReportsNothing() {
            Outcome outcome = reading(readings.connected(
                    at("10:03"), at("09:00"),
                    stable("GE1", at("10:03")), stable("GE2", at("10:03"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:03"), null, null, at("09:00")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
        }

        @Test
        void theFirstHealthyReadingAfterADeviceIncidentResolvesIt() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:05"), null, open("10:00", "10:05"), null),
                    Map.of());

            Outcome resolution = reading(readings.connected(at("10:08"), at("10:07")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:08"), null, null, at("10:07")),
                                    Map.of()),
                            List.of(deviceResolved("10:00", "10:08")), false),
                    resolution);

            Outcome outcome = reading(readings.connected(at("10:11"), at("10:07")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:11"), null, null, at("10:07")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
        }

        @Test
        void theFirstHealthyReadingAfterALinkIncidentResolvesIt() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:12"), null, null, null),
                    Map.of("GE1", open("10:00", "10:10")));

            Outcome outcome = reading(
                    readings.connected(at("10:15"), at("09:00"), stable("GE1", at("10:15"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:15"), null, null, at("09:00")),
                                    Map.of()),
                            List.of(linkResolved("GE1", "10:00", "10:15")), false),
                    outcome);
        }

        @Test
        void aDeviceThatGoesDownAgainAfterRecoveringStartsANewHold() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:10"), null, null, at("10:10")), Map.of());

            Outcome beforeTheHoldRan = reading(readings.offline(at("10:22"), at("10:20")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:22"), null,
                                            pending("10:20", "10:25"), at("10:10")),
                                    Map.of()),
                            List.of(), false),
                    beforeTheHoldRan);

            Outcome outcome = reading(readings.offline(at("10:25"), at("10:20")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:25"), null,
                                            open("10:20", "10:25"), at("10:10")),
                                    Map.of()),
                            List.of(deviceOpened("10:20", "10:25")), false),
                    outcome);
        }

        @Test
        void theEdgeStateTimeOfARecoveryIsBothTheResolutionAndTheFloorForItsLinks() {
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.connected(
                    at("10:08"), at("10:07"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:08"), null, null, at("10:07")),
                                    Map.of("GE1", pending("10:07", "10:17"))),
                            List.of(
                                    deviceOpened("10:00", "10:08"),
                                    deviceResolved("10:00", "10:08")),
                            false),
                    outcome);
        }
    }

    @Nested
    class AnOfflineDeviceIsTheProblemNotItsLinks {

        @Test
        void anOfflineDeviceRaisesOneIncidentNotOnePerLink() {
            Outcome outcome = reading(readings.offline(
                    at("10:12"), at("10:00"),
                    disconnectedWhileOffline("GE1", at("10:00")),
                    disconnectedWhileOffline("GE2", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:12"), null, open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(deviceOpened("10:00", "10:12")), false),
                    outcome);
        }

        @Test
        void aLinkFailureStillOnHoldIsDroppedWhenTheDeviceGoesOffline() {
            reading(readings.connected(at("10:03"), at("09:00"), disconnected("GE1", at("10:00"))));
            reading(readings.offline(
                    at("10:06"), at("10:05"), disconnectedWhileOffline("GE1", at("10:00"))));

            Outcome outcome = reading(readings.offline(
                    at("10:12"), at("10:05"), disconnectedWhileOffline("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:12"), null, open("10:05", "10:10"), at("09:00")),
                                    Map.of()),
                            List.of(deviceOpened("10:05", "10:12")), false),
                    outcome);
            assertEquals(List.of(deviceOpened("10:05", "10:12")), reported);
        }

        @Test
        void aLinkStillDownAfterTheDeviceRecoversStartsAFreshHoldFromTheRecovery() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:12"), null, pending("10:12", "10:17"), null),
                    Map.of());

            Outcome recovery = reading(readings.connected(
                    at("10:15"), at("10:14"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:15"), null, null, at("10:14")),
                                    Map.of("GE1", pending("10:14", "10:24"))),
                            List.of(), false),
                    recovery);

            Outcome outcome = reading(readings.connected(
                    at("10:24"), at("10:14"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:24"), null, null, at("10:14")),
                                    Map.of("GE1", open("10:14", "10:24"))),
                            List.of(linkOpened("GE1", "10:14", "10:24")), false),
                    outcome);
        }

        @Test
        void aNeverActivatedReadingBetweenTheOutageAndTheRecoveryKeepsTheLinkFloor() {
            reading(readings.offline(at("10:02"), at("10:00")));
            reading(readings.neverActivated(at("10:05")));

            Outcome outcome = reading(readings.connected(
                    at("10:20"), at("10:19"), disconnected("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:20"), null, null, at("10:19")),
                                    Map.of("GE1", pending("10:19", "10:29"))),
                            List.of(), false),
                    outcome);
            assertEquals(List.of(), reported);
        }

        @Test
        void aLinkIncidentAlreadyOpenIsNotResolvedByTheDeviceGoingOffline() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:12"), null, null, null),
                    Map.of("GE1", open("10:00", "10:10")));

            Outcome whileOffline = reading(readings.offline(
                    at("10:15"), at("10:14"), disconnectedWhileOffline("GE1", at("10:00"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:15"), null,
                                            pending("10:14", "10:19"), null),
                                    Map.of("GE1", open("10:00", "10:10"))),
                            List.of(), false),
                    whileOffline);

            Outcome outcome = reading(readings.connected(
                    at("10:17"), at("10:16"), stable("GE1", at("10:17"))));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:17"), null, null, at("10:16")),
                                    Map.of()),
                            List.of(linkResolved("GE1", "10:00", "10:17")), false),
                    outcome);
        }
    }

    @Nested
    class NeverActivatedIsNotMonitored {

        @Test
        void aNeverActivatedDeviceRaisesNoIncidentHoweverLongItStaysThatWay() {
            deviceIsNew("EDGE-9");

            Outcome outcome = null;
            for (int minute = 0; minute <= 30; minute += 3) {
                outcome = reading(
                        readings.neverActivated(at("10:00").plus(Duration.ofMinutes(minute))));
            }

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState("EDGE-9", at("10:30"), null, null, null),
                                    Map.of()),
                            List.of(), false),
                    outcome);
            assertEquals(List.of(), reported);
        }

        @Test
        void aDeviceOnHoldThatIsReportedAsNeverActivatedRaisesNoIncident() {
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.neverActivated(at("10:05")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:05"), null, null, at("09:00")),
                                    Map.of()),
                            List.of(), false),
                    outcome);
        }

        @Test
        void aNeverActivatedReadingDoesNotCountAsARecovery() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:05"), null, open("10:00", "10:05"), null),
                    Map.of());

            Outcome outcome = reading(readings.neverActivated(at("10:08")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:08"), null, open("10:00", "10:05"), null),
                                    Map.of()),
                            List.of(), false),
                    outcome);
        }

        @Test
        void aNeverActivatedReadingDropsPendingLinkHoldsAndLeavesOpenOnesOpen() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:12"), null, pending("10:10", "10:15"), null),
                    holds("GE1", pending("10:05", "10:15"), "GE2", open("10:00", "10:10")));

            Outcome outcome = reading(readings.neverActivated(at("10:14")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:14"), null, null, null),
                                    Map.of("GE2", open("10:00", "10:10"))),
                            List.of(), false),
                    outcome);
        }
    }

    @Nested
    class ReadingsAreJudgedInTheOrderTheyWereTaken {

        @Test
        void anOlderReadingThatArrivesLateCannotUndoANewerOne() {
            reading(readings.offline(at("10:06"), at("10:00")));

            Outcome outcome = reading(readings.connected(at("10:03"), at("10:02")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:06"), null, open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(), true),
                    outcome);
            assertEquals(List.of(deviceOpened("10:00", "10:06")), reported);
        }

        @Test
        void anOlderOfflineReadingCannotReopenARecoveredDevice() {
            reading(readings.connected(at("10:06"), at("10:03")));

            Outcome outcome = reading(readings.offline(at("10:02"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(EDGE_1, at("10:06"), null, null, at("10:03")),
                                    Map.of()),
                            List.of(), true),
                    outcome);
        }

        @Test
        void aLateReadingIsDroppedAndLeavesARunningHoldUntouched() {
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.offline(at("10:01"), at("09:58")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:02"), null,
                                            pending("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(), true),
                    outcome);
        }
    }

    @Nested
    class EveryIncidentSaysWhoIsAffected {

        @Test
        void anIncidentCarriesTheCustomerAndSiteOfTheDevice() {
            readings = readings.withCompany(NORTHWIND);
            reading(readings.offline(at("10:02"), at("10:00")));

            Outcome outcome = reading(readings.offline(at("10:05"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:05"), NORTHWIND,
                                            open("10:00", "10:05"), at("09:00")),
                                    Map.of()),
                            List.of(Incident.opened(
                                    IncidentType.DEVICE_OUTAGE, EDGE_1, null,
                                    at("10:00"), at("10:05"), NORTHWIND)),
                            false),
                    outcome);
        }

        @Test
        void aDeviceMissingFromCompanyInventoryStillGetsAnIncident() {
            deviceIsNew("EDGE-19");

            Outcome outcome = reading(readings.offline(at("10:06"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            "EDGE-19", at("10:06"), null,
                                            open("10:00", "10:05"), null),
                                    Map.of()),
                            List.of(Incident.opened(
                                    IncidentType.DEVICE_OUTAGE, "EDGE-19", null,
                                    at("10:00"), at("10:06"), null)),
                            false),
                    outcome);
        }

        @Test
        void anUnmanagedDeviceStillGetsAnIncident() {
            deviceIsNew("EDGE-23");
            readings = readings.withCompany(PINE_RIDGE);

            Outcome outcome = reading(readings.offline(at("10:06"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            "EDGE-23", at("10:06"), PINE_RIDGE,
                                            open("10:00", "10:05"), null),
                                    Map.of()),
                            List.of(Incident.opened(
                                    IncidentType.DEVICE_OUTAGE, "EDGE-23", null,
                                    at("10:00"), at("10:06"), PINE_RIDGE)),
                            false),
                    outcome);
        }
    }

    @Nested
    class TheEarliestDeadlineDrivesTheTimer {

        @Test
        void theEarliestDeadlineIsTheSoonestPendingHoldOfTheDeviceOrItsLinks() {
            IncidentState waiting = new IncidentState(
                    new DeviceState(EDGE_1, at("10:02"), null, pending("10:00", "10:05"), null),
                    holds("GE1", pending("10:00", "10:10"), "GE2", pending("09:58", "10:03")));

            assertEquals(Optional.of(at("10:03")), waiting.earliestDeadline());
        }

        @Test
        void anOpenHoldNeedsNoTimerSoItHasNoEarliestDeadline() {
            IncidentState alreadyReported = new IncidentState(
                    new DeviceState(EDGE_1, at("10:12"), null, open("10:00", "10:05"), null),
                    Map.of("GE1", open("10:00", "10:10")));

            assertEquals(Optional.empty(), alreadyReported.earliestDeadline());
        }

        @Test
        void aHealthyEdgeHasNoEarliestDeadline() {
            assertEquals(Optional.empty(), IncidentState.initial(EDGE_1).earliestDeadline());
        }

        @Test
        void theTimerOpensOnlyTheHoldsWhoseDeadlineHasPassed() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:02"), null, pending("10:00", "10:05"), null),
                    Map.of("GE1", pending("10:00", "10:10")));

            Outcome outcome = timerAt(at("10:06"));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:02"), null, open("10:00", "10:05"), null),
                                    Map.of("GE1", pending("10:00", "10:10"))),
                            List.of(deviceOpened("10:00", "10:06")), false),
                    outcome);
            assertEquals(Optional.of(at("10:10")), outcome.state().earliestDeadline());
        }

        @Test
        void theTimerReportsTheDeviceBeforeItsLinks() {
            state = new IncidentState(
                    new DeviceState(EDGE_1, at("10:02"), null, pending("10:00", "10:05"), null),
                    holds("GE1", pending("09:50", "10:00"), "GE2", pending("09:55", "10:05")));

            Outcome outcome = timerAt(at("10:10"));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            EDGE_1, at("10:02"), null, open("10:00", "10:05"), null),
                                    holds("GE1", open("09:50", "10:00"),
                                            "GE2", open("09:55", "10:05"))),
                            List.of(
                                    deviceOpened("10:00", "10:10"),
                                    linkOpened("GE1", "09:50", "10:10"),
                                    linkOpened("GE2", "09:55", "10:10")),
                            false),
                    outcome);
        }
    }

    @Nested
    class AnEdgeTheJobHasNotSeenBefore {

        @Test
        void theFirstReadingOfAnUnseenEdgeStartsFromNothing() {
            Outcome outcome = IncidentStateMachine.apply(
                    null, Readings.forDevice("EDGE-7").offline(at("10:06"), at("10:00")));

            assertEquals(
                    new Outcome(
                            new IncidentState(
                                    new DeviceState(
                                            "EDGE-7", at("10:06"), null,
                                            open("10:00", "10:05"), null),
                                    Map.of()),
                            List.of(Incident.opened(
                                    IncidentType.DEVICE_OUTAGE, "EDGE-7", null,
                                    at("10:00"), at("10:06"), null)),
                            false),
                    outcome);
        }
    }

    @Nested
    class AHoldCannotEndBeforeItStarts {

        @Test
        void aDeadlineBeforeItsStartIsRefusedWithItsReason() {
            IllegalArgumentException refused = assertThrows(
                    IllegalArgumentException.class,
                    () -> new Hold(Phase.PENDING, at("10:05"), at("10:00")));

            assertEquals(
                    "hold deadline 2026-12-07T10:00:00Z is before its start"
                            + " 2026-12-07T10:05:00Z: a hold ends once its period has run, so it"
                            + " cannot end before the device went down. Build it with"
                            + " Hold.pending(startedAt, period) so the deadline is derived from"
                            + " the start.",
                    refused.getMessage());
        }

    }

    @Nested
    class ADroppedReadingReportsNothing {

        @Test
        void anOutcomeThatBothDropsAReadingAndReportsAnIncidentIsRefusedWithItsReason() {
            IllegalArgumentException refused = assertThrows(
                    IllegalArgumentException.class,
                    () -> new Outcome(
                            IncidentState.initial(EDGE_1),
                            List.of(deviceOpened("10:00", "10:05")), true));

            assertEquals(
                    "a dropped reading reported 1 incident(s), the first being"
                            + " EDGE-1:DEVICE_OUTAGE:1796637600: a reading older than one already"
                            + " applied is not judged at all, so it can report nothing. Report it"
                            + " with Outcome.late(state), which keeps the state as it was and"
                            + " reports no incident.",
                    refused.getMessage());
        }
    }

    private Outcome reading(Reading reading) {
        Outcome outcome = IncidentStateMachine.apply(state, reading);
        state = outcome.state();
        reported.addAll(outcome.incidents());
        return outcome;
    }

    private Outcome timerAt(Instant at) {
        Outcome outcome = IncidentStateMachine.openDue(state, at);
        state = outcome.state();
        reported.addAll(outcome.incidents());
        return outcome;
    }

    /** Starts again from a device the job has no state for, with no company. */
    private void deviceIsNew(String serialNumber) {
        readings = Readings.forDevice(serialNumber);
        state = IncidentState.initial(serialNumber);
    }

    private static Hold pending(String startedAt, String deadline) {
        return new Hold(Phase.PENDING, at(startedAt), at(deadline));
    }

    private static Hold open(String startedAt, String deadline) {
        return new Hold(Phase.OPEN, at(startedAt), at(deadline));
    }

    private static Incident deviceOpened(String startedAt, String openedAt) {
        return Incident.opened(
                IncidentType.DEVICE_OUTAGE, EDGE_1, null, at(startedAt), at(openedAt), null);
    }

    private static Incident deviceResolved(String startedAt, String resolvedAt) {
        return Incident.resolved(
                IncidentType.DEVICE_OUTAGE, EDGE_1, null, at(startedAt), at(resolvedAt), null);
    }

    private static Incident linkOpened(String interfaceName, String startedAt, String openedAt) {
        return Incident.opened(
                IncidentType.LINK_FAILURE, EDGE_1, interfaceName,
                at(startedAt), at(openedAt), null);
    }

    private static Incident linkResolved(
            String interfaceName, String startedAt, String resolvedAt) {
        return Incident.resolved(
                IncidentType.LINK_FAILURE, EDGE_1, interfaceName,
                at(startedAt), at(resolvedAt), null);
    }
}
