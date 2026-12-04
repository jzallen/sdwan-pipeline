# Polling sequence

Two schedule ticks, 3 minutes apart. Each host is polled in its own run, so a slow host never delays a fast one. `host_1` and `host_2` finish before the next tick. `host_3` takes the full 3 minutes, so its next run starts while the previous one is finishing; up to 2 `host_3` runs are allowed at once.

```mermaid
sequenceDiagram
    autonumber
    participant S as Schedule (every 3 min)
    participant R1 as Run host_1
    participant R2 as Run host_2
    participant R3 as Run host_3
    participant API as Vendor API
    participant K as network-events

    Note over S: t = 0
    S->>R1: start
    S->>R2: start
    S->>R3: start
    Note over R1,R3: each run loads the cached inventory asset (no API call)
    R1->>API: GET /vendor/host_1/devices
    R2->>API: GET /vendor/host_2/devices
    R3->>API: GET /vendor/host_3/devices
    API-->>R1: 100 edges (t = 1 min)
    R1->>K: 100 enriched records
    API-->>R2: 200 edges (t = 2 min)
    R2->>K: 200 enriched records

    Note over S: t = 3 min
    S->>R1: start (previous host_1 run done)
    S->>R2: start (previous host_2 run done)
    S->>R3: start (2nd host_3 run, limit is 2)
    API-->>R3: 1,000 edges from the t = 0 call
    R3->>K: 1,000 enriched records
    Note over R3,K: overlapping host_3 runs are safe:<br/>each record is a complete reading with its own observedAt
```
