package exercise.incidents.domain;

import java.time.Instant;

/** What the caller must do with the key's hold timer after a decision. */
public sealed interface TimerInstruction {

    /** No timer change. */
    TimerInstruction KEEP = new Keep();

    /** Delete the key's timer: the hold it was waiting on has ended or opened. */
    TimerInstruction CANCEL = new Cancel();

    /** Register a timer at {@code at}, in reading time: a hold has started. */
    record Start(Instant at) implements TimerInstruction {
    }

    record Cancel() implements TimerInstruction {
    }

    record Keep() implements TimerInstruction {
    }
}
