# Incident state machine

`IncidentRule` runs the same machine for each device (5-minute hold) and for each of its links (10-minute hold). Each key is a device's serial or a link's `serial|interface`. All times are reading times (`observedAt`). The hold's deadline is the time of the down check that started it, plus the hold.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Healthy

    Healthy --> Healthy: up, link unknown or not monitored / nothing
    Healthy --> Pending: down / start timer at deadline

    Pending --> Pending: down or not monitored, before deadline / keep timer
    Pending --> Healthy: up or link unknown, before deadline / cancel timer
    Pending --> Open: timer fires / emit OPENED
    Pending --> Open: any check at or past deadline / emit OPENED, cancel timer, then apply the check to Open

    Open --> Open: down, link unknown or not monitored / nothing
    Open --> Healthy: up / emit RESOLVED
```

- **Opening.** `openedAt` is the deadline, whether the timer or a check opened the hold. A healthy check at or past the deadline opens the incident and then resolves it, so `OPENED` and `RESOLVED` are published together.
- **Stale checks.** Before anything above, a check whose `observedAt` is not newer than the key's last applied check is dropped and counted in `staleChecksDropped`. It changes no state.
- **Device offline overrides its links.** While the device is not up, each link's check is unknown. That drops a pending link hold, and leaves an open link incident open.
- **Not monitored.** A device the vendor doesn't monitor, such as a never-activated one, is neither down nor up. It starts no hold, keeps a pending one, and doesn't resolve an open incident.

[ADR-0003](../adr/0003-incident-identity-from-reading-time.md#state-machine) has the full transition table.
