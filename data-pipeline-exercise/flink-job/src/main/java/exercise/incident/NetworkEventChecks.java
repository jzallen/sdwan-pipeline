package exercise.incident;

import exercise.model.ParseResult;
import exercise.model.ReadingParser;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The checks one {@code network-events} record yields. A record that cannot be
 * read is reported at WARN and dropped, so one bad record cannot stop the job.
 */
public final class NetworkEventChecks implements FlatMapFunction<String, Check> {

    private static final Logger LOG = LoggerFactory.getLogger(NetworkEventChecks.class);

    @Override
    public void flatMap(String record, Collector<Check> out) {
        ParseResult result = ReadingParser.parse(record);
        if (result instanceof ParseResult.Parsed parsed) {
            Check.of(parsed.reading()).forEach(out::collect);
        } else if (result instanceof ParseResult.Failed failed) {
            LOG.warn("dropped unreadable network-events record: {}; body was {}",
                    failed.reason(), failed.raw());
        }
    }
}
