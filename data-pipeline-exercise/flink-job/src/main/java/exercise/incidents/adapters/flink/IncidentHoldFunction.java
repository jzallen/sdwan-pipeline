package exercise.incidents.adapters.flink;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Decision;
import exercise.incidents.domain.Incident;
import exercise.incidents.domain.IncidentRule;
import exercise.incidents.domain.TimerInstruction;
import java.time.Instant;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Runs {@link IncidentRule} for one key. The rule decides; this function only
 * keeps the key's hold in Flink state and carries out each {@link Decision}:
 * it stores the resulting hold, registers or deletes the processing-time hold
 * timer as told, and emits the incident.
 */
public final class IncidentHoldFunction extends KeyedProcessFunction<String, Check, Incident> {

    private transient ValueState<StoredHold> hold;
    private transient ValueState<Long> timerAt;

    @Override
    public void open(OpenContext openContext) {
        hold = getRuntimeContext().getState(new ValueStateDescriptor<>("incident-hold", FlinkTypes.STORED_HOLD));
        timerAt = getRuntimeContext().getState(new ValueStateDescriptor<>("incident-hold-timer", Types.LONG));
    }

    @Override
    public void processElement(Check check, Context ctx, Collector<Incident> out) throws Exception {
        apply(IncidentRule.onCheck(StoredHold.toDomain(hold.value()), check), ctx.timerService(), out);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Incident> out) throws Exception {
        timerAt.clear();
        apply(IncidentRule.onTimer(StoredHold.toDomain(hold.value()), Instant.ofEpochMilli(timestamp)),
                ctx.timerService(), out);
    }

    private void apply(Decision decision, TimerService timers, Collector<Incident> out) throws Exception {
        StoredHold stored = StoredHold.of(decision.resultingHold());
        if (stored == null) {
            hold.clear();
        } else {
            hold.update(stored);
        }
        TimerInstruction timer = decision.timer();
        if (timer instanceof TimerInstruction.Start start) {
            long at = timers.currentProcessingTime() + start.after().toMillis();
            timers.registerProcessingTimeTimer(at);
            timerAt.update(at);
        } else if (timer instanceof TimerInstruction.Cancel) {
            Long at = timerAt.value();
            if (at != null) {
                timers.deleteProcessingTimeTimer(at);
                timerAt.clear();
            }
        }
        decision.incident().ifPresent(out::collect);
    }
}
