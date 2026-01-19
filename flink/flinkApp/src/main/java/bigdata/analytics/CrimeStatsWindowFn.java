package bigdata.analytics;

import bigdata.classes.CrimeAgg;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

public class CrimeStatsWindowFn extends ProcessWindowFunction<CrimeStatsAcc, CrimeAgg, String, TimeWindow> {

    private final String groupAttribute;
    private final String windowType;
    private final String windowDuration;
    private final String slideDuration;
    private final String eventStart;
    private final String eventEnd;
    private final String source;

    private static final DateTimeFormatter ISO_MILLIS_Z =
            DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'")
                    .withZone(ZoneOffset.UTC);

    public CrimeStatsWindowFn(String groupAttribute,
                              String windowType,
                              String windowDuration,
                              String slideDuration,
                              String eventStart,
                              String eventEnd,
                              String source) {
        this.groupAttribute = groupAttribute;
        this.windowType = windowType;
        this.windowDuration = windowDuration;
        this.slideDuration = slideDuration;
        this.eventStart = eventStart;
        this.eventEnd = eventEnd;
        this.source = source;
    }

    @Override
    public void process(String key, Context ctx, Iterable<CrimeStatsAcc> elements, Collector<CrimeAgg> out) {

        CrimeStatsAcc acc = elements.iterator().hasNext() ? elements.iterator().next() : new CrimeStatsAcc();
        if (acc.count <= 0) return;
        CrimeAgg a = new CrimeAgg();

        a.group_attribute = (groupAttribute == null || groupAttribute.trim().isEmpty()) ? "primary_type" : groupAttribute.trim();
        a.group_value = (key == null || key.trim().isEmpty()) ? "UNKNOWN" : key.trim();

        a.window_start = ISO_MILLIS_Z.format(Instant.ofEpochMilli(ctx.window().getStart()));
        a.window_end   = ISO_MILLIS_Z.format(Instant.ofEpochMilli(ctx.window().getEnd()));
        a.count_val = acc.count;

        if (acc.countX == 0) {
            a.min_val = null;
            a.max_val = null;
            a.avg_val = null;
            a.stddev_val = null;
        } else {
            a.min_val = acc.min;
            a.max_val = acc.max;
            a.avg_val = acc.mean;

            a.stddev_val = (acc.countX >= 2) ? Math.sqrt(acc.m2 / (acc.countX - 1)) : null;
        }

        a.window_type = windowType;
        a.window_duration = windowDuration;
        a.slide_duration = slideDuration;
        a.event_start = eventStart;
        a.event_end = eventEnd;
        a.source = source;
        out.collect(a);

        System.out.println(
            "[FLINK][WINDOW_EMIT] group=" + a.group_attribute + ":" + a.group_value +
            " window=[" + a.window_start + " -> " + a.window_end + "]" +
            " count=" + a.count_val +
            " min=" + a.min_val + " max=" + a.max_val +
            " avg=" + a.avg_val + " stddev=" + a.stddev_val +
            " eventRange=[" + a.event_start + " -> " + a.event_end + "]"
        );

    }
}
