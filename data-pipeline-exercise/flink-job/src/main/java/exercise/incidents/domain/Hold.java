package exercise.incidents.domain;

/**
 * What a key remembers while it is down. The first down check says when the
 * hold started and whom to name. A key with no hold is healthy.
 */
public sealed interface Hold {

    Check firstDown();

    /** Down, and still waiting out its hold: no incident yet. */
    record Pending(Check firstDown) implements Hold {
    }

    /** Down past its hold: the incident has been opened. */
    record Open(Check firstDown) implements Hold {
    }
}
