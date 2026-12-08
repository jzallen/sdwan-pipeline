package exercise.incidents.domain;

import java.time.Duration;

/** What the caller must do with the key's hold timer after a decision. */
public sealed interface TimerInstruction {

    /** No timer change. */
    TimerInstruction KEEP = new Keep();

    /** Delete the key's timer: the hold it was waiting on has ended. */
    TimerInstruction CANCEL = new Cancel();

    /** Register a timer {@code after} from now: a hold has started. */
    record Start(Duration after) implements TimerInstruction {
    }

    record Cancel() implements TimerInstruction {
    }

    record Keep() implements TimerInstruction {
    }
}
