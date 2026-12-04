# Incident state machine

The same machine runs for each device (5-minute hold) and for each of its links (10-minute hold). The deadline is the vendor's down-since time plus the hold.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Healthy

    Healthy --> Pending: bad reading / set deadline

    Pending --> Pending: bad reading before deadline / keep deadline
    Pending --> Healthy: healthy, recovered before deadline / emit nothing
    Pending --> Open: bad reading at or past deadline / emit OPENED
    Pending --> Open: timer fires / emit OPENED
    Pending --> Healthy: healthy, recovered at or past deadline / emit OPENED then RESOLVED

    Open --> Open: bad reading / emit nothing
    Open --> Healthy: healthy reading / emit RESOLVED
```

Two rules sit outside the machine:

- **Device offline overrides its links.** While the device is offline, pending link timers are cancelled and no new ones start. A link incident that was already open stays open.
- **Not monitored.** A never-activated device cancels pending timers and emits nothing. An open incident stays open until the device is seen connected.
