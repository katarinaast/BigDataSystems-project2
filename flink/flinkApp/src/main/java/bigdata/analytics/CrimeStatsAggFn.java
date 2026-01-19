package bigdata.analytics;

import bigdata.classes.CrimeEvent;
import org.apache.flink.api.common.functions.AggregateFunction;

public class CrimeStatsAggFn implements AggregateFunction<CrimeEvent, CrimeStatsAcc, CrimeStatsAcc> {

    private final String statsField;
    public CrimeStatsAggFn(String statsField) {
        this.statsField = statsField == null ? "x_coordinate" : statsField.trim();
    }
    @Override
    public CrimeStatsAcc createAccumulator() {
        return new CrimeStatsAcc();
    }

    @Override
    public CrimeStatsAcc add(CrimeEvent value, CrimeStatsAcc acc) {
            acc.count++;

            Double v = readNumeric(value, statsField);
            if (v == null) return acc;

            acc.countX++;
            long n = acc.countX;

            if (n == 1) {
                acc.min = v;
                acc.max = v;
                acc.mean = v;
                acc.m2 = 0.0;
                return acc;
            }

            if (v < acc.min) acc.min = v;
            if (v > acc.max) acc.max = v;

            double delta = v - acc.mean;
            acc.mean += delta / n;
            double delta2 = v - acc.mean;
            acc.m2 += delta * delta2;

            return acc;
    }

    private Double readNumeric(CrimeEvent e, String field) {
        if (e == null || field == null) return null;

        String f = field.trim().toLowerCase();

        String raw;
        switch (f) {
            case "x_coordinate":
            case "x":
                raw = e.xCoordinate; 
                break;

            case "y_coordinate":
            case "y":
                raw = e.yCoordinate;
                break;

            case "latitude":
                raw = e.latitude;
                break;

            case "longitude":
                raw = e.longitude;
                break;

            case "year":
                raw = e.year;
                break;

            case "district":
                raw = e.district;
                break;

            case "ward":
                raw = e.ward;
                break;

            case "community_area":
                raw = e.communityArea;
                break;

            case "beat":
                raw = e.beat;
                break;

            default:
                return null;
        }

        if (raw == null) return null;
        raw = raw.trim();
        if (raw.isEmpty()) return null;

        try {
            return Double.parseDouble(raw);
        } catch (Exception ex) {
            return null;
        }
    }

    @Override
    public CrimeStatsAcc getResult(CrimeStatsAcc acc) {
        return acc;
    }

    @Override
    public CrimeStatsAcc merge(CrimeStatsAcc a, CrimeStatsAcc b) {
        if (a == null) return b;
        if (b == null) return a;

        CrimeStatsAcc out = new CrimeStatsAcc();

        out.count = a.count + b.count;

        if (a.countX == 0 && b.countX == 0) {
            return out; 
        }

        if (a.countX == 0) {
            out.countX = b.countX;
            out.min = b.min;
            out.max = b.max;
            out.mean = b.mean;
            out.m2 = b.m2;
            return out;
        }
        if (b.countX == 0) {
            out.countX = a.countX;
            out.min = a.min;
            out.max = a.max;
            out.mean = a.mean;
            out.m2 = a.m2;
            return out;
        }

        out.countX = a.countX + b.countX;
        out.min = Math.min(a.min, b.min);
        out.max = Math.max(a.max, b.max);

        double delta = b.mean - a.mean;
        out.mean = (a.mean * a.countX + b.mean * b.countX) / out.countX;
        out.m2 = a.m2 + b.m2 + delta * delta * a.countX * b.countX / out.countX;

        return out;
    }

    private Double parseX(CrimeEvent e) {
        try {
            String raw = e.xCoordinate;
            if (raw == null) return null;
            raw = raw.trim();
            if (raw.isEmpty()) return null;
            return Double.parseDouble(raw);
        } catch (Exception ex) {
            return null;
        }
    }
}
