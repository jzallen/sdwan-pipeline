package exercise.incident;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import exercise.model.DeviceStatus;
import exercise.model.Incident;
import exercise.model.IncidentEvent;
import exercise.model.IncidentType;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import net.jqwik.api.Arbitraries;
import net.jqwik.api.Arbitrary;
import net.jqwik.api.Combinators;
import net.jqwik.api.ForAll;
import net.jqwik.api.Property;
import net.jqwik.api.Provide;
import net.jqwik.api.statistics.Statistics;

/**
 * What must hold for any life an edge can have, however its readings fall,
 * whichever of them arrive late and whenever the timer wakes: the stream of
 * incidents on {@code network-incidents} tells one story per incident.
 */
class IncidentStateMachinePropertyTest {

    @Property
    void neverTwoOpenedForTheSameIncidentId(@ForAll("edgeTimelines") EdgeTimeline timeline) {
        Set<String> opened = new HashSet<>();
        for (Incident incident : reportedBy(timeline)) {
            if (incident.event() == IncidentEvent.OPENED) {
                assertTrue(
                        opened.add(incident.incidentId()),
                        () -> "opened twice: " + incident.incidentId());
            }
        }
    }

    @Property
    void everyResolvedFollowsAnOpenedWithTheSameIncidentId(
            @ForAll("edgeTimelines") EdgeTimeline timeline) {
        Set<String> opened = new HashSet<>();
        for (Incident incident : reportedBy(timeline)) {
            if (incident.event() == IncidentEvent.OPENED) {
                opened.add(incident.incidentId());
            } else {
                assertTrue(
                        opened.contains(incident.incidentId()),
                        () -> "resolved what was never opened: " + incident.incidentId());
            }
        }
    }

    @Property
    void atMostOneIncidentIsOpenForAKeyAtATime(@ForAll("edgeTimelines") EdgeTimeline timeline) {
        List<Incident> reported = reportedBy(timeline);
        Statistics.label("incidents reported").collect(sizeBand(reported.size()));
        Set<String> open = new HashSet<>();
        for (Incident incident : reported) {
            String key = keyOf(incident);
            if (incident.event() == IncidentEvent.OPENED) {
                assertTrue(open.add(key), () -> "a second incident opened for " + key);
            } else {
                assertTrue(open.remove(key), () -> "nothing was open for " + key);
            }
        }
    }

    @Property
    void anOutageThatReallyOutlastedTheHoldIsOpenedOnceFromItsTrueDownTime(
            @ForAll("edgeTimelines") EdgeTimeline timeline) {
        List<Incident> reported = reportedBy(timeline);
        List<Instant> mustBeOpened = timeline.outagesThatMustBeOpened();
        Statistics.label("outages that must be opened").collect(sizeBand(mustBeOpened.size()));
        for (Instant down : mustBeOpened) {
            List<Incident> opened = reported.stream()
                    .filter(incident -> incident.event() == IncidentEvent.OPENED)
                    .filter(incident -> incident.type() == IncidentType.DEVICE_OUTAGE)
                    .filter(incident -> incident.startedAt().equals(down))
                    .toList();

            assertEquals(
                    1, opened.size(),
                    () -> "the device was really down from " + down + " for at least the hold,"
                            + " and seen down past its deadline, so exactly one incident should"
                            + " have opened from that time, not " + opened);
        }
    }

    @Property
    void noLinkIncidentStartsWhileItsDeviceWasReallyUnreachable(
            @ForAll("edgeTimelines") EdgeTimeline timeline) {
        List<Incident> reported = reportedBy(timeline);
        Statistics.label("link incidents opened").collect(sizeBand(
                (int) reported.stream()
                        .filter(incident -> incident.event() == IncidentEvent.OPENED)
                        .filter(incident -> incident.type() == IncidentType.LINK_FAILURE)
                        .count()));
        for (Incident incident : reported) {
            if (incident.event() != IncidentEvent.OPENED
                    || incident.type() != IncidentType.LINK_FAILURE) {
                continue;
            }
            // A link hold starts at its last activity or at the device's own
            // recovery, whichever is later, and both of those fall inside the
            // healthy stretch the hold was started in.
            assertEquals(
                    DeviceStatus.HEALTHY, timeline.deviceStatusAt(incident.startedAt()),
                    () -> "link incident " + incident.incidentId() + " is counted from a time the"
                            + " device itself was not reachable, so the hold lost the floor of the"
                            + " device's recovery");
        }
    }

    @Provide
    Arbitrary<EdgeTimeline> edgeTimelines() {
        Arbitrary<List<Integer>> deviceGaps = minutes(1, 20);
        Arbitrary<List<Integer>> deviceChoices =
                Arbitraries.integers().between(0, 1).list().ofMinSize(1).ofMaxSize(8);
        Arbitrary<List<Integer>> firstLinkGaps = minutes(1, 25);
        Arbitrary<List<Integer>> secondLinkGaps = minutes(1, 25);
        Arbitrary<List<Integer>> readingGaps =
                Arbitraries.integers().between(1, 4).list().ofMinSize(5).ofMaxSize(40);
        Arbitrary<List<Integer>> swapRolls =
                Arbitraries.integers().between(0, 99).list().ofMinSize(1).ofMaxSize(40);
        Arbitrary<List<Integer>> tickMinutes =
                Arbitraries.integers().between(0, 150).list().ofMaxSize(6);
        return Combinators
                .combine(
                        deviceGaps, deviceChoices, firstLinkGaps, secondLinkGaps,
                        readingGaps, swapRolls, tickMinutes)
                .as((device, choices, firstLink, secondLink, readings, swaps, ticks) ->
                        EdgeTimeline.of(
                                "SIM-1-00042", device, choices, firstLink, secondLink,
                                readings, swaps, ticks));
    }

    private static Arbitrary<List<Integer>> minutes(int least, int most) {
        return Arbitraries.integers().between(least, most).list().ofMinSize(1).ofMaxSize(8);
    }

    private static List<Incident> reportedBy(EdgeTimeline timeline) {
        IncidentState state = IncidentState.initial(timeline.serialNumber());
        List<Incident> reported = new ArrayList<>();
        for (TimelineStep step : timeline.steps()) {
            Outcome outcome;
            if (step instanceof TimelineStep.Arrival arrival) {
                outcome = IncidentStateMachine.apply(state, arrival.reading());
            } else {
                outcome = IncidentStateMachine.openDue(state, ((TimelineStep.Tick) step).at());
            }
            state = outcome.state();
            reported.addAll(outcome.incidents());
        }
        return reported;
    }

    /** The logical key an incident belongs to: the device, or one of its links. */
    private static String keyOf(Incident incident) {
        return incident.interfaceName() == null
                ? incident.serialNumber()
                : incident.serialNumber() + "|" + incident.interfaceName();
    }

    private static String sizeBand(int reported) {
        if (reported == 0) {
            return "none";
        }
        return reported < 4 ? "one to three" : "four or more";
    }
}
