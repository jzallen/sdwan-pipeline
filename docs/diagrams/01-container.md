# Container view

What runs, and how data moves between the parts. The two Kafka topics are the contract between the producer and the incident job.

```mermaid
flowchart LR
    api["Vendor + company API<br/><small>given; hosts answer in 1, 2, 3 min</small>"]
    dagster["Dagster<br/><small>poll, enrich, publish</small>"]
    events[("network-events<br/><small>Kafka; full snapshot per poll</small>")]
    flink["Flink job<br/><small>hold timers, incidents</small>"]
    incidents[("network-incidents<br/><small>Kafka; OPENED / RESOLVED</small>")]
    ui["Kafka UI / console consumer<br/><small>verification</small>"]

    api -->|"edges, inventory"| dagster
    dagster -->|"one record per edge, key = serial"| events
    events --> flink
    flink -->|"key = serial"| incidents
    incidents --> ui

    classDef built fill:#EEEDFE,stroke:#534AB7,color:#3C3489
    classDef topic fill:#E1F5EE,stroke:#0F6E56,color:#085041
    classDef given fill:#F1EFE8,stroke:#5F5E5A,color:#444441
    class dagster,flink built
    class events,incidents topic
    class api,ui given
```

Purple: built in this exercise. Green: Kafka topics. Grey: given.
