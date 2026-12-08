package exercise.incidents.adapters.flink;

import exercise.incidents.domain.Check;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

/**
 * Event time for the incident job (ADR-0003). A check's timestamp is its
 * reading's {@code observedAt}, and the watermark is the newest
 * {@code observedAt} seen minus {@link #ALLOWANCE}.
 *
 * <p>The watermark moves right after each check that raises it, never on
 * Flink's wall-clock interval. With one partition and parallelism 1 it then
 * lands at the same point in the data on every run, so a fast replay fires
 * hold timers exactly where the live run did. Flink's own
 * {@code forBoundedOutOfOrderness} emits only on the interval.
 */
public final class ReadingTimeWatermarks implements WatermarkGenerator<Check> {

    /** How far behind the newest reading the watermark runs, for out-of-order readings. */
    public static final Duration ALLOWANCE = Duration.ofMinutes(4);

    private long emitted = Long.MIN_VALUE;

    public static WatermarkStrategy<Check> strategy() {
        return WatermarkStrategy.<Check>forGenerator(context -> new ReadingTimeWatermarks())
                .withTimestampAssigner((check, recordTimestamp) -> check.at().toEpochMilli());
    }

    @Override
    public void onEvent(Check check, long eventTimestamp, WatermarkOutput output) {
        long watermark = eventTimestamp - ALLOWANCE.toMillis();
        if (watermark > emitted) {
            emitted = watermark;
            output.emitWatermark(new Watermark(watermark));
        }
    }

    @Override
    public void onPeriodicEmit(WatermarkOutput output) {
        // Never on the wall clock: see the class comment.
    }
}
