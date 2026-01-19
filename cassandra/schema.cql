DROP KEYSPACE IF EXISTS bigdata;

CREATE KEYSPACE bigdata WITH REPLICATION = {
  'class' : 'SimpleStrategy',
  'replication_factor' : 1
};

USE bigdata;

DROP TABLE IF EXISTS bigdata.crime_aggregate;

CREATE TABLE bigdata.crime_aggregate (
  group_attribute text,
  group_value text,
  window_start timestamp,
  window_end timestamp,

  count_val int,
  min_val double,
  max_val double,
  avg_val double,
  stddev_val double,

  window_type text,
  window_duration text,
  slide_duration text,

  event_start timestamp,
  event_end timestamp,

  source text,

  PRIMARY KEY ((group_attribute, group_value), window_start)
) WITH CLUSTERING ORDER BY (window_start DESC);
