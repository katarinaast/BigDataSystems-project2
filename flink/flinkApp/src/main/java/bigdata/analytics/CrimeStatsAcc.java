package bigdata.analytics;

import java.io.Serializable;

public class CrimeStatsAcc implements Serializable {

    // count(*) svih eventova koji su ušli u prozor (posle filtera)
    public long count = 0;

    // count validnih numeričkih vrednosti za STATS_FIELD
    public long countX = 0;

    public double min = 0.0;
    public double max = 0.0;

    // Welford: mean i m2
    public double mean = 0.0;
    public double m2 = 0.0;

    public CrimeStatsAcc() {}
}
