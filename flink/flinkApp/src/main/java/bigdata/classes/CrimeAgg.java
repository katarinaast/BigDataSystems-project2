package bigdata.classes;

public class CrimeAgg {
    public String group_attribute;
    public String group_value;

    public String window_start;
    public String window_end;

    public long count_val;

    public Double min_val;
    public Double max_val;
    public Double avg_val;
    public Double stddev_val;

    public String window_type;
    public String window_duration;
    public String slide_duration;

    public String event_start;
    public String event_end;

    public String source;

    public CrimeAgg() {}
}
