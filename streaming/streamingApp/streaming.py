from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os, sys

kafka_input = os.getenv("KAFKA_INPUT_TOPIC", "crime-events")
kafka_output = os.getenv("KAFKA_OUTPUT_TOPIC", "crime-agg")
kafka_url = os.getenv("KAFKA_URL", "kafka:9092")
window_type = os.getenv("WINDOW_TYPE", "tumbling").strip().lower()
window_duration = os.getenv("WINDOW_DURATION", "60 seconds").strip()
slide_duration = os.getenv("SLIDE_DURATION", "60 seconds").strip()
checkpoint_location = os.getenv("CHECKPOINT_LOCATION", "/tmp/chk-crime-agg")

event_start = os.getenv("EVENT_START")
event_end = os.getenv("EVENT_END")

group_by = os.getenv("GROUP_BY", "primary_type").strip()
ALLOWED_GROUP_BY = {"primary_type", "district", "ward", "community_area", "beat"}
if group_by not in ALLOWED_GROUP_BY:
    print(f"ERROR: GROUP_BY must be one of {sorted(ALLOWED_GROUP_BY)}")
    sys.exit(1)

stats_field = os.getenv("STATS_FIELD", "x_coordinate").strip()
ALLOWED_STATS_FIELDS = {"x_coordinate", "y_coordinate", "latitude", "longitude", "year"}
if stats_field not in ALLOWED_STATS_FIELDS:
    print(f"ERROR: STATS_FIELD must be one of {sorted(ALLOWED_STATS_FIELDS)}")
    sys.exit(1)

if window_type not in ["tumbling", "sliding"]:
    print("ERROR: WINDOW_TYPE must be tumbling or sliding")
    sys.exit(1)

if window_type == "tumbling":
    slide_duration = window_duration

crimeSchema = StructType([
    StructField("id", StringType()),
    StructField("case_number", StringType()),
    StructField("date", StringType()),
    StructField("block", StringType()),
    StructField("iucr", StringType()),
    StructField("primary_type", StringType()),
    StructField("description", StringType()),
    StructField("location_description", StringType()),
    StructField("arrest", StringType()),
    StructField("domestic", StringType()),
    StructField("beat", StringType()),
    StructField("district", StringType()),
    StructField("ward", StringType()),
    StructField("community_area", StringType()),
    StructField("fbi_code", StringType()),
    StructField("x_coordinate", StringType()),
    StructField("y_coordinate", StringType()),
    StructField("year", StringType()),
    StructField("updated_on", StringType()),
    StructField("latitude", StringType()),
    StructField("longitude", StringType()),
    StructField("location", StringType())
])

spark = (SparkSession.builder
    .appName("CrimeAnalytics")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_url)
    .option("failOnDataLoss", "false")
    .option("subscribe", kafka_input)
    .load())

df = (raw.selectExpr("CAST(value AS STRING) as json")
        .select(from_json(col("json"), crimeSchema).alias("data"))
        .select("data.*"))

df = df.withColumn("event_ts", to_timestamp(col("date"), "MM/dd/yyyy hh:mm:ss a"))
df = df.withColumn("proc_ts", current_timestamp())
df = df.filter(col("event_ts").isNotNull()).filter(col(group_by).isNotNull())
if event_start and event_start.strip():
    df = df.filter(col("event_ts") >= to_timestamp(lit(event_start.strip()), "yyyy-MM-dd'T'HH:mm:ssX"))
if event_end and event_end.strip():
    df = df.filter(col("event_ts") < to_timestamp(lit(event_end.strip()), "yyyy-MM-dd'T'HH:mm:ssX"))
df = df.withColumn("stats_val", col(stats_field).cast("double"))

agg = (df.groupBy(
        window(col("proc_ts"), window_duration, slide_duration),
        col(group_by).alias("group_value")
    )
    .agg(
        count("*").alias("count_val"),
        min(col("stats_val")).alias("min_val"),
        max(col("stats_val")).alias("max_val"),
        avg(col("stats_val")).alias("avg_val"),
        stddev(col("stats_val")).alias("stddev_val"),
    )
    .withColumn("window_start", date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    .withColumn("window_end", date_format(col("window.end"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"))
    .drop("window")
    .withColumn("group_attribute", lit(group_by))
    .withColumn("stats_field", lit(stats_field))
    .withColumn("window_type", lit(window_type))
    .withColumn("window_duration", lit(str(int(window_duration.split()[0]))))
    .withColumn("slide_duration", lit(str(int(slide_duration.split()[0]))))
    .withColumn("event_start", lit(os.getenv("EVENT_START")))
    .withColumn("event_end", lit(os.getenv("EVENT_END")))
    .withColumn("source", lit("spark"))
)

(agg.selectExpr("to_json(struct(*)) as value")
    .writeStream
    .format("kafka")
    .option("kafka.bootstrap.servers", kafka_url)
    .option("topic", kafka_output)
    .option("checkpointLocation", checkpoint_location)
    .outputMode("update")
    .start())

(agg.writeStream
    .format("console")
    .outputMode("update")
    .option("truncate", False)
    .start())

spark.streams.awaitAnyTermination()
