package exercise.incidents.adapters.flink;

import exercise.incidents.domain.Check;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.BoundedOutOfOrdernessWatermarks;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;

/**
 * Event time for the incident job (ADR-0003). A check's timestamp is its
 * reading's {@code observedAt}, and the watermark trails the newest
 * {@code observedAt} seen by {@link #ALLOWANCE}, as in Flink's
 * {@code forBoundedOutOfOrderness}.
 *
 * <p>The one change: Flink's generator emits only on the wall-clock
 * auto-watermark interval, so a fast replay would fire hold timers at
 * different points in the data than the live run. This one also emits right
 * after each check. With one partition and parallelism 1 the watermark then
 * lands at the same point in the data on every run. The periodic emit still
 * runs, but between checks it repeats the last watermark, which Flink ignores.
 */
public final class ReadingTimeWatermarks extends BoundedOutOfOrdernessWatermarks<Check> {

    /** How far behind the newest reading the watermark runs, for out-of-order readings. */
    public static final Duration ALLOWANCE = Duration.ofMinutes(4);

    public ReadingTimeWatermarks() {
        super(ALLOWANCE);
    }

    public static WatermarkStrategy<Check> strategy() {
        return WatermarkStrategy.<Check>forGenerator(context -> new ReadingTimeWatermarks())
                .withTimestampAssigner((check, recordTimestamp) -> check.at().toEpochMilli());
    }

    @Override
    public void onEvent(Check check, long eventTimestamp, WatermarkOutput output) {
        super.onEvent(check, eventTimestamp, output);
        onPeriodicEmit(output);
    }
}
