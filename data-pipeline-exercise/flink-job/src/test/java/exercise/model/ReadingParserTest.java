package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * What {@link ReadingParser} makes of the records the vendor simulator
 * publishes on {@code network-events}, from a healthy edge to a record that is
 * not a reading at all. The offline record follows the example in
 * docs/verification/network-events.md; the others follow the simulator's
 * edge cases listed there.
 */
class ReadingParserTest {

    private static final Company CONTOSO = new Company(
            "C-CONTOSO",
            "Contoso Logistics",
            "SITE-1021",
            "Dallas site 1021",
            "Dallas",
            "Texas",
            -5,
            "Managed",
            "Silver");

    private static final Company NORTHWIND = new Company(
            "C-NORTH",
            "Northwind Clinics",
            "SITE-1001",
            "Chicago site 1001",
            "Chicago",
            "Illinois",
            -5,
            "Managed",
            "Gold");

    @Test
    @DisplayName("A healthy edge is read with its device, both its links and its company")
    void healthyReadingIsReadWithBothItsLinks() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00021",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "CONNECTED",
                  "edgeStateTime": "2026-08-30T12:00:00Z",
                  "deviceStatus": "HEALTHY",
                  "links": [
                    {
                      "interface": "GE1",
                      "state": "STABLE",
                      "lastActive": "2026-09-01T00:09:30Z",
                      "linkStatus": "HEALTHY",
                      "circuitId": "CKT-SIM-1-00021-GE1",
                      "carrier": "Metro Fiber"
                    },
                    {
                      "interface": "GE2",
                      "state": "STABLE",
                      "lastActive": "2026-09-01T00:09:45Z",
                      "linkStatus": "HEALTHY",
                      "circuitId": "CKT-SIM-1-00021-GE2",
                      "carrier": "Coast Cable"
                    }
                  ],
                  "inventoryMatched": true,
                  "company": {
                    "companyId": "C-CONTOSO",
                    "companyName": "Contoso Logistics",
                    "siteId": "SITE-1021",
                    "siteName": "Dallas site 1021",
                    "city": "Dallas",
                    "region": "Texas",
                    "utcOffsetHours": -5,
                    "managementStatus": "Managed",
                    "serviceTier": "Silver"
                  },
                  "runId": "11111111-1111-4111-8111-111111111111"
                }
                """;

        Reading reading = parsed(record);

        assertEquals(
                new Reading(
                        1,
                        "SIM-1-00021",
                        "host_1",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.CONNECTED,
                        Instant.parse("2026-08-30T12:00:00Z"),
                        DeviceStatus.HEALTHY,
                        List.of(
                                new Link(
                                        "GE1",
                                        LinkState.STABLE,
                                        Instant.parse("2026-09-01T00:09:30Z"),
                                        LinkStatus.HEALTHY,
                                        "CKT-SIM-1-00021-GE1",
                                        "Metro Fiber"),
                                new Link(
                                        "GE2",
                                        LinkState.STABLE,
                                        Instant.parse("2026-09-01T00:09:45Z"),
                                        LinkStatus.HEALTHY,
                                        "CKT-SIM-1-00021-GE2",
                                        "Coast Cable")),
                        true,
                        CONTOSO,
                        "11111111-1111-4111-8111-111111111111"),
                reading);
    }

    @Test
    @DisplayName("An offline edge is read as an outage whose links report UNKNOWN over their raw DISCONNECTED")
    void offlineReadingKeepsTheRawLinkStateUnderAnUnknownStatus() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00001",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "OFFLINE",
                  "edgeStateTime": "2026-09-01T00:00:00Z",
                  "deviceStatus": "OUTAGE",
                  "links": [
                    {
                      "interface": "GE1",
                      "state": "DISCONNECTED",
                      "lastActive": "2026-09-01T00:00:00Z",
                      "linkStatus": "UNKNOWN",
                      "circuitId": "CKT-SIM-1-00001-GE1",
                      "carrier": "Metro Fiber"
                    },
                    {
                      "interface": "GE2",
                      "state": "DISCONNECTED",
                      "lastActive": "2026-09-01T00:00:00Z",
                      "linkStatus": "UNKNOWN",
                      "circuitId": "CKT-SIM-1-00001-GE2",
                      "carrier": "Coast Cable"
                    }
                  ],
                  "inventoryMatched": true,
                  "company": {
                    "companyId": "C-NORTH",
                    "companyName": "Northwind Clinics",
                    "siteId": "SITE-1001",
                    "siteName": "Chicago site 1001",
                    "city": "Chicago",
                    "region": "Illinois",
                    "utcOffsetHours": -5,
                    "managementStatus": "Managed",
                    "serviceTier": "Gold"
                  },
                  "runId": "22222222-2222-4222-8222-222222222222"
                }
                """;

        Reading reading = parsed(record);

        assertEquals(
                new Reading(
                        1,
                        "SIM-1-00001",
                        "host_1",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.OFFLINE,
                        Instant.parse("2026-09-01T00:00:00Z"),
                        DeviceStatus.OUTAGE,
                        List.of(
                                new Link(
                                        "GE1",
                                        LinkState.DISCONNECTED,
                                        Instant.parse("2026-09-01T00:00:00Z"),
                                        LinkStatus.UNKNOWN,
                                        "CKT-SIM-1-00001-GE1",
                                        "Metro Fiber"),
                                new Link(
                                        "GE2",
                                        LinkState.DISCONNECTED,
                                        Instant.parse("2026-09-01T00:00:00Z"),
                                        LinkStatus.UNKNOWN,
                                        "CKT-SIM-1-00001-GE2",
                                        "Coast Cable")),
                        true,
                        NORTHWIND,
                        "22222222-2222-4222-8222-222222222222"),
                reading);
    }

    @Test
    @DisplayName("A record without a state-change time or a last-active time is read with those times null")
    void missingStateTimesAreReadAsNull() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00002",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "OFFLINE",
                  "deviceStatus": "OUTAGE",
                  "links": [
                    {
                      "interface": "GE1",
                      "state": "DISCONNECTED",
                      "linkStatus": "UNKNOWN",
                      "circuitId": null,
                      "carrier": null
                    }
                  ],
                  "inventoryMatched": false,
                  "company": null,
                  "runId": "33333333-3333-4333-8333-333333333333"
                }
                """;

        Reading reading = parsed(record);

        assertEquals(
                new Reading(
                        1,
                        "SIM-1-00002",
                        "host_1",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.OFFLINE,
                        null,
                        DeviceStatus.OUTAGE,
                        List.of(
                                new Link(
                                        "GE1",
                                        LinkState.DISCONNECTED,
                                        null,
                                        LinkStatus.UNKNOWN,
                                        null,
                                        null)),
                        false,
                        null,
                        "33333333-3333-4333-8333-333333333333"),
                reading);
    }

    @Test
    @DisplayName("A field the contract does not mention is ignored")
    void aFieldOutsideTheContractIsIgnored() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00021",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "CONNECTED",
                  "edgeStateTime": "2026-08-30T12:00:00Z",
                  "deviceStatus": "HEALTHY",
                  "links": [],
                  "inventoryMatched": false,
                  "company": null,
                  "runId": "44444444-4444-4444-8444-444444444444",
                  "vendorFirmwareVersion": "4.2.1",
                  "pollDurationSeconds": 12
                }
                """;

        Reading reading = parsed(record);

        assertEquals(
                new Reading(
                        1,
                        "SIM-1-00021",
                        "host_1",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.CONNECTED,
                        Instant.parse("2026-08-30T12:00:00Z"),
                        DeviceStatus.HEALTHY,
                        List.of(),
                        false,
                        null,
                        "44444444-4444-4444-8444-444444444444"),
                reading);
    }

    @Test
    @DisplayName("An edge with no inventory row is read without a company")
    void unmatchedDeviceIsReadWithoutACompany() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00019",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "CONNECTED",
                  "edgeStateTime": "2026-08-30T12:00:00Z",
                  "deviceStatus": "HEALTHY",
                  "links": [
                    {
                      "interface": "GE1",
                      "state": "STABLE",
                      "lastActive": "2026-09-01T00:09:30Z",
                      "linkStatus": "HEALTHY",
                      "circuitId": null,
                      "carrier": null
                    }
                  ],
                  "inventoryMatched": false,
                  "company": null,
                  "runId": "55555555-5555-4555-8555-555555555555"
                }
                """;

        Reading reading = parsed(record);

        assertEquals(
                new Reading(
                        1,
                        "SIM-1-00019",
                        "host_1",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.CONNECTED,
                        Instant.parse("2026-08-30T12:00:00Z"),
                        DeviceStatus.HEALTHY,
                        List.of(
                                new Link(
                                        "GE1",
                                        LinkState.STABLE,
                                        Instant.parse("2026-09-01T00:09:30Z"),
                                        LinkStatus.HEALTHY,
                                        null,
                                        null)),
                        false,
                        null,
                        "55555555-5555-4555-8555-555555555555"),
                reading);
    }

    @Test
    @DisplayName("A never-activated edge is read as not monitored, with no links to judge")
    void neverActivatedReadingIsReadWithoutLinks() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00020",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "NEVER_ACTIVATED",
                  "edgeStateTime": "2026-08-01T00:00:00Z",
                  "deviceStatus": "NOT_MONITORED",
                  "links": [],
                  "inventoryMatched": true,
                  "company": {
                    "companyId": "C-NORTH",
                    "companyName": "Northwind Clinics",
                    "siteId": "SITE-1001",
                    "siteName": "Chicago site 1001",
                    "city": "Chicago",
                    "region": "Illinois",
                    "utcOffsetHours": -5,
                    "managementStatus": "Managed",
                    "serviceTier": "Gold"
                  },
                  "runId": "66666666-6666-4666-8666-666666666666"
                }
                """;

        Reading reading = parsed(record);

        assertEquals(
                new Reading(
                        1,
                        "SIM-1-00020",
                        "host_1",
                        Instant.parse("2026-09-01T00:10:00Z"),
                        EdgeState.NEVER_ACTIVATED,
                        Instant.parse("2026-08-01T00:00:00Z"),
                        DeviceStatus.NOT_MONITORED,
                        List.of(),
                        true,
                        NORTHWIND,
                        "66666666-6666-4666-8666-666666666666"),
                reading);
    }

    @Test
    @DisplayName("A record whose JSON is cut short is refused, not thrown")
    void malformedJsonIsRefusedWithTheRecordItCameFrom() {
        String record = "{\"schemaVersion\": 1, \"serialNumber\": \"SIM-1-00001\"";

        ParseResult result = ReadingParser.parse(record);

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, result);
        assertEquals(record, failed.raw());
        assertTrue(
                failed.reason().startsWith(
                        "A network-events record could not be read as a reading:"),
                failed.reason());
    }

    @Test
    @DisplayName("A record whose body is JSON null is refused, not read as a missing reading")
    void jsonNullBodyIsRefused() {
        ParseResult result = ReadingParser.parse("null");

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, result);
        assertEquals("null", failed.raw());
    }

    @Test
    @DisplayName("A record with no serial number is refused, naming the field it lacks")
    void aRecordWithoutASerialNumberIsRefused() {
        String record = """
                {
                  "schemaVersion": 1,
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "OFFLINE",
                  "edgeStateTime": "2026-09-01T00:00:00Z",
                  "deviceStatus": "OUTAGE",
                  "links": [],
                  "inventoryMatched": false,
                  "company": null,
                  "runId": "77777777-7777-4777-8777-777777777777"
                }
                """;

        ParseResult result = ReadingParser.parse(record);

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, result);
        assertEquals(record, failed.raw());
        assertTrue(failed.reason().contains("'serialNumber'"), failed.reason());
    }

    @Test
    @DisplayName("A record reporting a state the contract never declared is refused, naming that state")
    void anUndeclaredEdgeStateIsRefused() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00001",
                  "host": "host_1",
                  "observedAt": "2026-09-01T00:10:00Z",
                  "edgeState": "DECOMMISSIONED",
                  "edgeStateTime": "2026-09-01T00:00:00Z",
                  "deviceStatus": "OUTAGE",
                  "links": [],
                  "inventoryMatched": false,
                  "company": null,
                  "runId": "88888888-8888-4888-8888-888888888888"
                }
                """;

        ParseResult result = ReadingParser.parse(record);

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, result);
        assertEquals(record, failed.raw());
        assertTrue(failed.reason().contains("DECOMMISSIONED"), failed.reason());
    }

    @Test
    @DisplayName("A record whose observed time is not a time is refused")
    void aRecordWithAWronglyTypedTimeIsRefused() {
        String record = """
                {
                  "schemaVersion": 1,
                  "serialNumber": "SIM-1-00001",
                  "host": "host_1",
                  "observedAt": "the middle of the night",
                  "edgeState": "OFFLINE",
                  "edgeStateTime": "2026-09-01T00:00:00Z",
                  "deviceStatus": "OUTAGE",
                  "links": [],
                  "inventoryMatched": false,
                  "company": null,
                  "runId": "99999999-9999-4999-8999-999999999999"
                }
                """;

        ParseResult result = ReadingParser.parse(record);

        ParseResult.Failed failed = assertInstanceOf(ParseResult.Failed.class, result);
        assertEquals(record, failed.raw());
        assertTrue(failed.reason().contains("observedAt"), failed.reason());
    }

    private static Reading parsed(String record) {
        ParseResult result = ReadingParser.parse(record);
        return assertInstanceOf(ParseResult.Parsed.class, result, reasonOf(result)).reading();
    }

    private static String reasonOf(ParseResult result) {
        if (result instanceof ParseResult.Failed failed) {
            return failed.reason();
        }
        return "";
    }
}
