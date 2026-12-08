package exercise.incidents;

/** The job's settings, read from the environment, with the local stack's defaults. */
public record Settings(String kafkaBootstrap, String networkEventsTopic, String networkIncidentsTopic) {

    public static Settings fromEnv() {
        return new Settings(
                getenv("KAFKA_BOOTSTRAP", "kafka:9093"),
                getenv("NETWORK_EVENTS_TOPIC", "network-events"),
                getenv("NETWORK_INCIDENTS_TOPIC", "network-incidents"));
    }

    private static String getenv(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
