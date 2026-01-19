package bigdata.util;

import java.time.*;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

public class TimeParser {

    private static final DateTimeFormatter FMT =
            DateTimeFormatter.ofPattern("MM/dd/yyyy hh:mm:ss a", Locale.US);

    private static final ZoneId ZONE = ZoneId.of("UTC"); // može i Europe/Belgrade

    public static long parseToMillis(String dateStr) {
        if (dateStr == null || dateStr.isEmpty()) return 0L;
        LocalDateTime ldt = LocalDateTime.parse(dateStr, FMT);
        return ldt.atZone(ZONE).toInstant().toEpochMilli();
    }
}
