"""Made-up vendor API payloads, shaped like the ASP.NET contracts.

Field names, the `yyyy-MM-ddTHH:mm:ssZ` timestamps and the `COMPANY-ONLY-*`
rows follow vendor-api/src/VendorApi/Contracts.cs and Simulator.cs. The first
edge also carries the contract fields the models do not read, so the parser is
exercised against the full body.
"""

HOST_CATALOG = [
    {
        "host": "host_1",
        "devicesPath": "/vendor/host_1/devices",
        "deviceCount": 100,
        "delayMinutes": 1,
    },
    {
        "host": "host_2",
        "devicesPath": "/vendor/host_2/devices",
        "deviceCount": 200,
        "delayMinutes": 2,
    },
    {
        "host": "host_3",
        "devicesPath": "/vendor/host_3/devices",
        "deviceCount": 1000,
        "delayMinutes": 3,
    },
]

CONNECTED_EDGE = {
    "id": 1000021,
    "serialNumber": "SIM-1-00021",
    "name": "edge-SIM-1-00021",
    "modelNumber": "edge610",
    "edgeState": "CONNECTED",
    "edgeStateTime": "2026-09-01T00:00:00Z",
    "lastContact": "2026-12-04T10:15:30Z",
    "serviceState": "IN_SERVICE",
    "logicalId": "00000000-0000-4000-8000-0000000f4255",
    "vendorSiteId": 5121,
    "links": [
        {
            "id": 10000211,
            "edgeId": 1000021,
            "interface": "GE1",
            "displayName": "SIM-1-00021 GE1",
            "ipAddress": "10.1.21.1",
            "state": "STABLE",
            "vpnState": "STABLE",
            "networkSide": "WAN",
            "networkType": "ETHERNET",
            "lastActive": "2026-12-04T10:15:30Z",
        },
        {
            "id": 10000212,
            "edgeId": 1000021,
            "interface": "GE2",
            "displayName": "SIM-1-00021 GE2",
            "ipAddress": "10.1.21.2",
            "state": "DISCONNECTED",
            "vpnState": "STABLE",
            "networkSide": "WAN",
            "networkType": "ETHERNET",
            "lastActive": "2026-12-04T10:06:00Z",
        },
    ],
}

OFFLINE_EDGE = {
    "serialNumber": "SIM-1-00001",
    "edgeState": "OFFLINE",
    "edgeStateTime": "2026-09-01T00:00:00Z",
    "links": [
        {
            "interface": "GE1",
            "state": "DISCONNECTED",
            "lastActive": "2026-09-01T00:00:00Z",
        },
        {
            "interface": "GE2",
            "state": "DISCONNECTED",
            "lastActive": "2026-09-01T00:00:00Z",
        },
    ],
}

NEVER_ACTIVATED_EDGE = {
    "serialNumber": "SIM-1-00020",
    "edgeState": "NEVER_ACTIVATED",
    "edgeStateTime": "2026-09-01T00:00:00Z",
    "links": [],
}

HOST_1_DEVICES = {
    "host": "host_1",
    "observedAt": "2026-12-04T10:15:30Z",
    "edges": [CONNECTED_EDGE, OFFLINE_EDGE, NEVER_ACTIVATED_EDGE],
}

VENDOR_MATCHED_ROW = {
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
        },
        {
            "interface": "GE2",
            "circuitId": "CKT-SIM-1-00021-GE2",
            "carrier": "Coast Cable",
            "displayName": "Chicago backup",
        },
    ],
}

COMPANY_ONLY_ROW = {
    "serialNumber": "COMPANY-ONLY-001",
    "edgeId": 9000001,
    "companyId": "C-DATUM",
    "companyName": "Datum Research",
    "siteId": "SITE-9001",
    "siteName": "Reykjavik site 9001",
    "city": "Reykjavik",
    "region": "Iceland",
    "utcOffsetHours": 0,
    "managementStatus": "Unmanaged",
    "serviceTier": "Silver",
    "links": [
        {
            "interface": "GE1",
            "circuitId": "CKT-COMPANY-ONLY-001-GE1",
            "carrier": "Metro Fiber",
            "displayName": "Reykjavik primary",
        },
        {
            "interface": "GE2",
            "circuitId": "CKT-COMPANY-ONLY-001-GE2",
            "carrier": "Coast Cable",
            "displayName": "Reykjavik backup",
        },
    ],
}

COMPANY_INVENTORY = {
    "observedAt": "2026-12-04T10:15:30Z",
    "devices": [VENDOR_MATCHED_ROW, COMPANY_ONLY_ROW],
}
