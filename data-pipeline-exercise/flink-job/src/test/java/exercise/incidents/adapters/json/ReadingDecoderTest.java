package exercise.incidents.adapters.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import exercise.incidents.domain.DeviceStatus;
import exercise.incidents.domain.EdgeState;
import exercise.incidents.domain.Link;
import exercise.incidents.domain.LinkStatus;
import exercise.incidents.domain.Reading;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ReadingDecoderTest {

    private static Reading parsed(String json) {
        return assertInstanceOf(ParseResult.Parsed.class, ReadingDecoder.decode(json)).reading();
    }

    @Test
    @DisplayName("A healthy reading with two links is mapped")
    void decode_HealthyReadingWithTwoLinks_MapsEveryField() {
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
    @DisplayName("An offline reading is an outage with unknown links keeping their raw state")
    void decode_OfflineReading_MapsOutageWithUnknownLinks() {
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
    @DisplayName("Missing edgeStateTime and lastActive are read as absent")
    void decode_MissingEdgeStateTimeAndLastActive_MapsThemToNull() {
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
    @DisplayName("A field outside the format is ignored")
    void decode_UnknownField_IgnoresIt() {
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
    @DisplayName("An unmatched device is parsed with no company")
    void decode_UnmatchedDevice_MapsNullCompany() {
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
    @DisplayName("A never-activated reading is not monitored, with no links")
    void decode_NeverActivatedReading_MapsNotMonitoredWithNoLinks() {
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
    @DisplayName("Malformed JSON is a parse failure")
    void decode_MalformedJson_ReturnsFailedWithRawRecord() {
        String record = "{\"serialNumber\": \"SIM-1-00001\"";

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, ReadingDecoder.decode(record));

        assertEquals(record, failed.raw());
    }

    @Test
    @DisplayName("A record without observedAt is a parse failure")
    void decode_MissingObservedAt_ReturnsFailedWithRawRecord() {
        String record = """
                {"serialNumber": "SIM-1-00001", "edgeState": "OFFLINE", "deviceStatus": "OUTAGE"}
                """;

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, ReadingDecoder.decode(record));

        assertEquals(record, failed.raw());
    }
}
