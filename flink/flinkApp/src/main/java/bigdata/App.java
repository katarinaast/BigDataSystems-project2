package bigdata;

import bigdata.analytics.CrimeStatsAggFn;
import bigdata.analytics.CrimeStatsWindowFn;
import bigdata.deserializers.CrimeAggSerializer;
import bigdata.deserializers.CrimeEventDeserializer;
import bigdata.classes.CrimeAgg;
import bigdata.classes.CrimeEvent;
import bigdata.util.TimeParser;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.functions.FilterFunction;

import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.WindowedStream;

import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer;

import java.util.Properties;
import java.util.Set;

public class App {

    private static String env(String key, String def) {
        String v = System.getenv(key);
        if (v == null) return def;
        v = v.trim();
        return v.isEmpty() ? def : v;
    }

    private static Boolean envBoolNullable(String key) {
        String v = System.getenv(key);
        if (v == null) return null;
        v = v.trim().toLowerCase();
        if (v.isEmpty()) return null;
        if (v.equals("true") || v.equals("1") || v.equals("yes") || v.equals("y") || v.equals("t")) return true;
        if (v.equals("false") || v.equals("0") || v.equals("no") || v.equals("n") || v.equals("f")) return false;
        throw new IllegalArgumentException(key + " must be true/false (got '" + System.getenv(key) + "')");
    }

    private static long parseSeconds(String s) {
        String trimmed = s.trim().toLowerCase();
        trimmed = trimmed.replace("seconds", "").replace("second", "").trim();
        return Long.parseLong(trimmed);
    }

    private static long parseIsoMillisNullable(String key, long def) {
        String v = System.getenv(key);
        if (v == null) return def;
        v = v.trim();
        if (v.isEmpty()) return def;
        try {
            return java.time.Instant.parse(v).toEpochMilli();
        } catch (Exception ex) {
            throw new IllegalArgumentException(key + " must be ISO-8601, e.g. 2023-09-16T00:00:00Z (got '" + v + "')");
        }
    }

    public static void main(String[] args) throws Exception {

        final String kafkaUrl = env("KAFKA_URL", "kafka:9092");
        final String inputTopic = env("KAFKA_INPUT_TOPIC", "crime-events");
        final String outputTopic = env("KAFKA_OUTPUT_TOPIC", "crime-agg");
        final String statsField = env("STATS_FIELD", "x_coordinate").trim();
        Set<String> allowedStats = Set.of(
                "x_coordinate","y_coordinate","latitude","longitude","year","district","ward","community_area","beat"
        );

        if (!allowedStats.contains(statsField.toLowerCase())) {
                throw new RuntimeException("STATS_FIELD must be one of " + allowedStats + ", got: " + statsField);
        }


        String windowType = env("WINDOW_TYPE", "tumbling").toLowerCase();
        long windowSeconds = parseSeconds(env("WINDOW_DURATION", "60"));
        long slideSeconds = parseSeconds(env("SLIDE_DURATION", "60"));

        if (!"tumbling".equals(windowType) && !"sliding".equals(windowType)) {
            throw new IllegalArgumentException("WINDOW_TYPE must be tumbling or sliding");
        }
        if (windowSeconds <= 0) {
            throw new IllegalArgumentException("WINDOW_DURATION must be > 0 seconds");
        }
        if ("tumbling".equals(windowType)) {
            slideSeconds = windowSeconds;
        } else {
            if (slideSeconds <= 0 || slideSeconds > windowSeconds) {
                throw new IllegalArgumentException("For sliding: 0 < SLIDE_DURATION <= WINDOW_DURATION");
            }
        }

        final String filterPrimaryType = System.getenv("FILTER_PRIMARY_TYPE");
        final Boolean filterArrest = envBoolNullable("FILTER_ARREST");
        final Boolean filterDomestic = envBoolNullable("FILTER_DOMESTIC");

        final long eventStartMillis = parseIsoMillisNullable("EVENT_START", Long.MIN_VALUE);
        final long eventEndMillis = parseIsoMillisNullable("EVENT_END", Long.MAX_VALUE);
        if (eventStartMillis >= eventEndMillis) {
            throw new IllegalArgumentException("EVENT_START must be < EVENT_END");
        }

        final String groupBy = env("GROUP_BY", "primary_type").toLowerCase();
        final Set<String> allowedGroupBy = Set.of("primary_type", "district", "ward", "community_area", "beat");
        if (!allowedGroupBy.contains(groupBy)) {
            throw new IllegalArgumentException("GROUP_BY must be one of " + allowedGroupBy);
        }

        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        DeserializationSchema<CrimeEvent> schema = new CrimeEventDeserializer();

        KafkaSource<CrimeEvent> source = KafkaSource.<CrimeEvent>builder()
                .setBootstrapServers(kafkaUrl)
                .setTopics(inputTopic)
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(schema))
                .build();

        DataStream<CrimeEvent> events =
                env.fromSource(source, WatermarkStrategy.noWatermarks(), "crime-events")
                        .filter((FilterFunction<CrimeEvent>) e -> e != null);

        DataStream<CrimeEvent> filtered = events
                .filter((FilterFunction<CrimeEvent>) e -> e.primaryType != null);

        filtered = filtered.filter((FilterFunction<CrimeEvent>) e -> {
            String ds = e.getDate();
            if (ds == null || ds.trim().isEmpty()) return false;
            long ms;
            try {
                ms = TimeParser.parseToMillis(ds);
            } catch (Exception ex) {
                return false;
            }
            return ms >= eventStartMillis && ms < eventEndMillis;
        });

        if (filterPrimaryType != null && !filterPrimaryType.trim().isEmpty()) {
            final String pt = filterPrimaryType.trim();
            filtered = filtered.filter((FilterFunction<CrimeEvent>) e -> pt.equals(e.getPrimaryType()));
        }

        if (filterArrest != null) {
            final boolean want = filterArrest;
            filtered = filtered.filter((FilterFunction<CrimeEvent>) e -> {
                Object a = e.getArrest();
                if (a == null) return false;
                if (a instanceof Boolean) return (Boolean) a == want;
                String s = a.toString().trim().toLowerCase();
                boolean val = s.equals("true") || s.equals("1") || s.equals("y") || s.equals("yes") || s.equals("t");
                return val == want;
            });
        }

        if (filterDomestic != null) {
            final boolean want = filterDomestic;
            filtered = filtered.filter((FilterFunction<CrimeEvent>) e -> {
                Object d = e.getDomestic();
                if (d == null) return false;
                if (d instanceof Boolean) return (Boolean) d == want;
                String s = d.toString().trim().toLowerCase();
                boolean val = s.equals("true") || s.equals("1") || s.equals("y") || s.equals("yes") || s.equals("t");
                return val == want;
            });
        }

        KeyedStream<CrimeEvent, String> keyed = filtered.keyBy(e -> {
            switch (groupBy) {
                case "district":
                    return safeStr(e.getDistrict());
                case "ward":
                    return safeStr(e.getWard());
                case "community_area":
                    return safeStr(e.getCommunityArea());
                case "beat":
                    return safeStr(e.getBeat());
                case "primary_type":
                default:
                    return safeStr(e.getPrimaryType());
            }
        });

        WindowedStream<CrimeEvent, String, TimeWindow> windowed;
        if ("tumbling".equals(windowType)) {
            windowed = keyed.window(TumblingProcessingTimeWindows.of(Time.seconds(windowSeconds)));
        } else {
            windowed = keyed.window(SlidingProcessingTimeWindows.of(Time.seconds(windowSeconds), Time.seconds(slideSeconds)));
        }

        final String eventStartStr = System.getenv("EVENT_START");
        final String eventEndStr = System.getenv("EVENT_END");

        DataStream<CrimeAgg> agg =
                windowed.aggregate(
                        new CrimeStatsAggFn(statsField),
                        new CrimeStatsWindowFn(
                                groupBy,
                                windowType,
                                String.valueOf(windowSeconds),
                                String.valueOf(slideSeconds),
                                eventStartStr,
                                eventEndStr,
                                "flink"
                        )
                );


        Properties props = new Properties();
        props.setProperty("bootstrap.servers", kafkaUrl);

        agg.addSink(new FlinkKafkaProducer<>(outputTopic, new CrimeAggSerializer(), props));
        agg.print();
        env.execute("CrimeAnalytics-Flink");
    }

    private static String safeStr(Object v) {
        if (v == null) return "UNKNOWN";
        String s = v.toString().trim();
        return s.isEmpty() ? "UNKNOWN" : s;
    }
}
