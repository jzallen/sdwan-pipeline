package exercise.incidents.adapters.flink;

import exercise.incidents.adapters.json.ParseResult;
import exercise.incidents.adapters.json.ReadingDecoder;
import exercise.incidents.domain.Check;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The checks one {@code network-events} record yields. A record that cannot be
 * read is reported at WARN and dropped, so one bad record cannot stop the job.
 */
public final class ChecksFromRecords implements FlatMapFunction<String, Check> {

    private static final Logger LOG = LoggerFactory.getLogger(ChecksFromRecords.class);
    private static final int MAX_LOGGED_BODY = 200;

    @Override
    public void flatMap(String record, Collector<Check> out) {
        ParseResult result = ReadingDecoder.decode(record);
        if (result instanceof ParseResult.Parsed parsed) {
            Check.of(parsed.reading()).forEach(out::collect);
            return;
        }
        // ParseResult is sealed: anything else is Failed, and a new variant
        // fails this cast loudly instead of being dropped without a word.
        ParseResult.Failed failed = (ParseResult.Failed) result;
        LOG.warn("dropped unreadable network-events record: {}; body starts {}",
                failed.reason(), abbreviate(failed.raw()));
    }

    /** Keeps a WARN line short when a producer sends something huge. */
    private static String abbreviate(String raw) {
        return raw == null || raw.length() <= MAX_LOGGED_BODY ? raw : raw.substring(0, MAX_LOGGED_BODY) + "...";
    }
}
