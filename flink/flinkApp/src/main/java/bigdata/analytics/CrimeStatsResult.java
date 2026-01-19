package bigdata.analytics;

import java.io.Serializable;

public class CrimeStatsResult implements Serializable {
    public long count;
    public Double min;
    public Double max;
    public Double avg;
    public Double stddev;

    public CrimeStatsResult() {}

    public CrimeStatsResult(long count, Double min, Double max, Double avg, Double stddev) {
        this.count = count;
        this.min = min;
        this.max = max;
        this.avg = avg;
        this.stddev = stddev;
    }
}
