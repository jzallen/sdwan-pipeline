package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReadingParserTest {

    private static Reading parsed(String json) {
        return assertInstanceOf(ParseResult.Parsed.class, ReadingParser.parse(json)).reading();
    }

    @Test
    void healthyReadingWithTwoLinksIsMapped() {
        Reading reading = parsed("""
                {"schemaVersion": 1, "serialNumber": "SIM-1-00021", "host": "host_1",
                 "observedAt": "2026-09-01T00:10:00Z", "edgeState": "CONNECTED",
                 "edgeStateTime": "2026-08-30T12:00:00Z", "deviceStatus": "HEALTHY",
                 "links": [
                   {"interface": "GE1", "state": "STABLE", "lastActive": "2026-09-01T00:09:30Z",
                    "linkStatus": "HEALTHY", "circuitId": "CKT-SIM-1-00021-GE1", "carrier": "Metro Fiber"},
                   {"interface": "GE2", "state": "STABLE", "lastActive": "2026-09-01T00:09:45Z",
                    "linkStatus": "HEALTHY", "circuitId": "CKT-SIM-1-00021-GE2", "carrier": "Coast Cable"}],
                 "inventoryMatched": true,
                 "company": {"companyId": "C-CONTOSO", "managementStatus": "Managed", "utcOffsetHours": -5},
                 "runId": "run-1"}
                """);

        assertEquals(
                new Reading(
                        "SIM-1-00021",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.CONNECTED,
                        Instant.parse("2026-08-30T12:00:00Z"),
                        DeviceStatus.HEALTHY,
                        List.of(
                                new Link("GE1", "STABLE", Instant.parse("2026-09-01T00:09:30Z"), LinkStatus.HEALTHY),
                                new Link("GE2", "STABLE", Instant.parse("2026-09-01T00:09:45Z"), LinkStatus.HEALTHY)),
                        "{\"companyId\":\"C-CONTOSO\",\"managementStatus\":\"Managed\",\"utcOffsetHours\":-5}"),
                reading);
    }

    @Test
    void offlineReadingIsAnOutageWithUnknownLinksKeepingTheirRawState() {
        Reading reading = parsed("""
                {"serialNumber": "SIM-1-00001", "observedAt": "2026-09-01T00:10:00Z",
                 "edgeState": "OFFLINE", "edgeStateTime": "2026-09-01T00:00:00Z", "deviceStatus": "OUTAGE",
                 "links": [{"interface": "GE1", "state": "DISCONNECTED",
                            "lastActive": "2026-09-01T00:00:00Z", "linkStatus": "UNKNOWN"}],
                 "company": null}
                """);

        assertEquals(
                new Reading(
                        "SIM-1-00001",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.OFFLINE,
                        Instant.parse("2026-09-01T00:00:00Z"),
                        DeviceStatus.OUTAGE,
                        List.of(new Link("GE1", "DISCONNECTED", Instant.parse("2026-09-01T00:00:00Z"), LinkStatus.UNKNOWN)),
                        null),
                reading);
    }

    @Test
    void missingEdgeStateTimeAndLastActiveAreReadAsAbsent() {
        Reading reading = parsed("""
                {"serialNumber": "SIM-1-00016", "observedAt": "2026-09-01T00:10:00Z",
                 "edgeState": "CONNECTED", "deviceStatus": "HEALTHY",
                 "links": [{"interface": "GE1", "state": "DISCONNECTED", "linkStatus": "FAILED"}]}
                """);

        assertEquals(
                new Reading(
                        "SIM-1-00016",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.CONNECTED,
                        null,
                        DeviceStatus.HEALTHY,
                        List.of(new Link("GE1", "DISCONNECTED", null, LinkStatus.FAILED)),
                        null),
                reading);
    }

    @Test
    void fieldOutsideTheFormatIsIgnored() {
        Reading reading = parsed("""
                {"serialNumber": "SIM-1-00021", "observedAt": "2026-09-01T00:10:00Z",
                 "edgeState": "CONNECTED", "deviceStatus": "HEALTHY", "links": [],
                 "firmware": "9.1"}
                """);

        assertEquals(
                new Reading("SIM-1-00021", Instant.parse("2026-09-01T00:10:00Z"), EdgeState.CONNECTED,
                        null, DeviceStatus.HEALTHY, List.of(), null),
                reading);
    }

    @Test
    void unmatchedDeviceIsParsedWithNoCompany() {
        Reading reading = parsed("""
                {"serialNumber": "SIM-1-00019", "observedAt": "2026-09-01T00:10:00Z",
                 "edgeState": "CONNECTED", "deviceStatus": "HEALTHY", "links": [],
                 "inventoryMatched": false, "company": null}
                """);

        assertEquals(
                new Reading("SIM-1-00019", Instant.parse("2026-09-01T00:10:00Z"), EdgeState.CONNECTED,
                        null, DeviceStatus.HEALTHY, List.of(), null),
                reading);
    }

    @Test
    void neverActivatedReadingIsNotMonitoredWithNoLinks() {
        Reading reading = parsed("""
                {"serialNumber": "SIM-1-00020", "observedAt": "2026-09-01T00:10:00Z",
                 "edgeState": "NEVER_ACTIVATED", "edgeStateTime": "2026-08-01T00:00:00Z",
                 "deviceStatus": "NOT_MONITORED", "links": []}
                """);

        assertEquals(
                new Reading("SIM-1-00020", Instant.parse("2026-09-01T00:10:00Z"), EdgeState.NEVER_ACTIVATED,
                        Instant.parse("2026-08-01T00:00:00Z"), DeviceStatus.NOT_MONITORED, List.of(), null),
                reading);
    }

    @Test
    void malformedJsonIsAParseFailure() {
        String record = "{\"serialNumber\": \"SIM-1-00001\"";

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, ReadingParser.parse(record));

        assertEquals(record, failed.raw());
    }

    @Test
    void recordWithoutObservedAtIsAParseFailure() {
        String record = """
                {"serialNumber": "SIM-1-00001", "edgeState": "OFFLINE", "deviceStatus": "OUTAGE"}
                """;

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, ReadingParser.parse(record));

        assertEquals(record, failed.raw());
    }
}
