"""What the Dagster resource asks `requests.get` for.

The `requests_get` fixture (tests/vendor_api/conftest.py) installs the shared
mock transport as `requests.get`. It answers only the `(url, timeout)` calls
it lists, so a returned body shows the resource requested that call.
"""

from sdwan_orchestration.vendor_api.resource import VendorApiResource

from .conftest import MockTransport, json_response


def test_list_hosts__configured_base_url_and_timeout__requests_that_url(
    requests_get: MockTransport,
) -> None:
    requests_get.responses[("http://configured:9000/vendor/hosts", 99.0)] = (
        json_response([])
    )

    hosts = VendorApiResource(
        base_url="http://configured:9000/", timeout_seconds=99.0
    ).list_hosts()

    assert hosts == []


def test_fetch_host_devices__through_the_resource__requests_the_devices_route(
    requests_get: MockTransport,
) -> None:
    devices = VendorApiResource(base_url="http://vendor-api.test:8080").fetch_host_devices(
        {
            "host": "host_1",
            "devicesPath": "/vendor/host_1/devices",
            "deviceCount": 1,
            "delayMinutes": 1,
        }
    )

    assert devices == {
        "host": "host_1",
        "observedAt": "2026-12-04T10:15:30Z",
        "edges": [
            {
                "serialNumber": "SIM-1-00021",
                "edgeState": "CONNECTED",
                "edgeStateTime": "2026-09-01T00:00:00Z",
                "links": [
                    {
                        "interface": "GE1",
                        "state": "STABLE",
                        "lastActive": "2026-12-04T10:15:30Z",
                    }
                ],
            }
        ],
    }


def test_fetch_company_inventory__through_the_resource__requests_the_inventory_route(
    requests_get: MockTransport,
) -> None:
    inventory = VendorApiResource(
        base_url="http://vendor-api.test:8080"
    ).fetch_company_inventory()

    assert inventory == {
        "observedAt": "2026-12-04T10:15:30Z",
        "devices": [
            {
                "serialNumber": "SIM-1-00021",
                "edgeId": 1000021,
                "companyId": "C-NORTH",
                "companyName": "Northwind Clinics",
                "siteId": "SITE-1021",
                "siteName": "Chicago site 1021",
                "city": "Chicago",
                "region": "Illinois",
                "utcOffsetHours": -5,
                "managementStatus": "Managed",
                "serviceTier": "Platinum",
                "links": [
                    {
                        "interface": "GE1",
                        "circuitId": "CKT-SIM-1-00021-GE1",
                        "carrier": "Metro Fiber",
                        "displayName": "Chicago primary",
                    }
                ],
            }
        ],
    }
