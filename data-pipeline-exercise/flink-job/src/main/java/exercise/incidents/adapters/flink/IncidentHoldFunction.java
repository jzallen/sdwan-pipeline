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
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Runs {@link IncidentRule} for one key. The rule decides; this function only
 * keeps the key's state in Flink and carries out each {@link Decision}: it
 * stores the resulting state, registers or deletes the event-time hold timer
 * as told, emits the incidents, and counts dropped stale checks.
 *
 * <p>Timers are event-time: one at a hold's deadline fires once the watermark
 * reaches it, so it fires at the same point in the data however fast the
 * topic is read.
 */
public final class IncidentHoldFunction extends KeyedProcessFunction<String, Check, Incident> {

    /** Checks dropped because they were not newer than their key's last applied check. */
    static final String STALE_CHECKS_METRIC = "staleChecksDropped";

    private transient ValueState<StoredKeyState> keyState;
    private transient ValueState<Long> timerAt;
    private transient Counter staleChecks;

    @Override
    public void open(OpenContext openContext) {
        keyState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("incident-key-state", FlinkTypes.STORED_KEY_STATE));
        timerAt = getRuntimeContext().getState(new ValueStateDescriptor<>("incident-hold-timer", Types.LONG));
        staleChecks = getRuntimeContext().getMetricGroup().counter(STALE_CHECKS_METRIC);
    }

    @Override
    public void processElement(Check check, Context ctx, Collector<Incident> out) throws Exception {
        apply(IncidentRule.onCheck(StoredKeyState.toDomain(keyState.value()), check), ctx.timerService(), out);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Incident> out) throws Exception {
        timerAt.clear();
        apply(IncidentRule.onTimer(StoredKeyState.toDomain(keyState.value()), Instant.ofEpochMilli(timestamp)),
                ctx.timerService(), out);
    }

    private void apply(Decision decision, TimerService timers, Collector<Incident> out) throws Exception {
        if (decision.stale()) {
            staleChecks.inc();
            return;
        }
        StoredKeyState stored = StoredKeyState.of(decision.resultingState());
        if (stored == null) {
            keyState.clear();
        } else {
            keyState.update(stored);
        }
        TimerInstruction timer = decision.timer();
        if (timer instanceof TimerInstruction.Start start) {
            long at = start.at().toEpochMilli();
            timers.registerEventTimeTimer(at);
            timerAt.update(at);
        } else if (timer instanceof TimerInstruction.Cancel) {
            Long at = timerAt.value();
            if (at != null) {
                timers.deleteEventTimeTimer(at);
                timerAt.clear();
            }
        }
        decision.incidents().forEach(out::collect);
    }
}
