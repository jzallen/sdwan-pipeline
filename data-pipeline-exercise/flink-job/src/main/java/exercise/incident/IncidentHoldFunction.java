package exercise.incident;

import exercise.incident.IncidentRule.Hold;
import exercise.incident.IncidentRule.Result;
import exercise.model.Incident;
import java.time.Instant;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

/**
 * Runs {@link IncidentRule} for one key, holding its hold in Flink state and
 * its hold timer in processing time. The rule decides; this function only
 * remembers, and keeps at most one timer per key alive: it registers one when a
 * hold starts and deletes it when that hold ends, so repeated down checks do
 * not restart the wait.
 */
public final class IncidentHoldFunction extends KeyedProcessFunction<String, Check, Incident> {

    private transient ValueState<Hold> hold;
    private transient ValueState<Long> timerAt;

    @Override
    public void open(OpenContext openContext) {
        hold = getRuntimeContext().getState(
                new ValueStateDescriptor<>("incident-hold", TypeInformation.of(Hold.class)));
        timerAt = getRuntimeContext().getState(
                new ValueStateDescriptor<>("incident-hold-timer", Types.LONG));
    }

    @Override
    public void processElement(Check check, Context ctx, Collector<Incident> out) throws Exception {
        Hold before = hold.value();
        Result result = IncidentRule.onCheck(before, check);
        store(result.hold());
        if (hasStarted(before, result.hold())) {
            long at = ctx.timerService().currentProcessingTime() + check.hold().toMillis();
            ctx.timerService().registerProcessingTimeTimer(at);
            timerAt.update(at);
        } else if (!isPending(result.hold())) {
            deleteTimer(ctx);
        }
        emit(result.incident(), out);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Incident> out) throws Exception {
        Result result = IncidentRule.onTimer(hold.value(), Instant.ofEpochMilli(timestamp));
        store(result.hold());
        timerAt.clear();
        emit(result.incident(), out);
    }

    private static boolean hasStarted(Hold before, Hold after) {
        return before == null && isPending(after);
    }

    private static boolean isPending(Hold hold) {
        return hold != null && !hold.open();
    }

    private void store(Hold next) throws Exception {
        if (next == null) {
            hold.clear();
        } else {
            hold.update(next);
        }
    }

    private void deleteTimer(Context ctx) throws Exception {
        Long at = timerAt.value();
        if (at != null) {
            ctx.timerService().deleteProcessingTimeTimer(at);
            timerAt.clear();
        }
    }

    private static void emit(Incident incident, Collector<Incident> out) {
        if (incident != null) {
            out.collect(incident);
        }
    }
}
