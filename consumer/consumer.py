from pyspark.sql import SparkSession
from pyspark import SparkConf
from pyspark.sql.functions import *
from pyspark.sql.types import *
import os

KAFKA_URL = os.getenv("KAFKA_URL", "kafka:9092")
INPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "crime-agg")
CASSANDRA_HOST = os.getenv("CASSANDRA_HOST", "cassandra")
CASSANDRA_PORT = os.getenv("CASSANDRA_PORT", "9042")
KEYSPACE = os.getenv("CASSANDRA_KEYSPACE", "bigdata")
TABLE = os.getenv("CASSANDRA_TABLE", "crime_aggregate")
CHECKPOINT = os.getenv("CHECKPOINT_LOCATION", "/tmp/chk-consumer-v2")

schema = StructType([
    StructField("group_attribute", StringType()),
    StructField("group_value", StringType()),
    StructField("window_start", StringType()),
    StructField("window_end", StringType()),
    StructField("count_val", LongType()),
    StructField("min_val", DoubleType()),
    StructField("max_val", DoubleType()),
    StructField("avg_val", DoubleType()),
    StructField("stddev_val", DoubleType()),
    StructField("window_type", StringType()),
    StructField("window_duration", StringType()),
    StructField("slide_duration", StringType()),
    StructField("event_start", StringType()),
    StructField("event_end", StringType()),
    StructField("source", StringType()),
])



def parse_iso_ts(colname: str):
    return coalesce(
        to_timestamp(col(colname), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
        to_timestamp(col(colname), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    )

def write_to_cassandra(df, epoch):
    if df.rdd.isEmpty():
        print("Empty batch → skipping")
        return

    out = (df
        .withColumn("group_attribute", coalesce(trim(col("group_attribute")), lit("primary_type")))
        .withColumn("group_value", coalesce(trim(col("group_value")), lit("UNKNOWN")))
        .withColumn("window_start_ts", parse_iso_ts("window_start"))
        .withColumn("window_end_ts", parse_iso_ts("window_end"))
        .withColumn("event_start_ts", parse_iso_ts("event_start"))
        .withColumn("event_end_ts", parse_iso_ts("event_end"))
        .withColumn("count_val", col("count_val").cast("int"))
        .filter(col("window_start_ts").isNotNull())
        .filter(length(col("group_attribute")) > 0)
        .filter(length(col("group_value")) > 0)

        .select(
            col("group_attribute"), col("group_value"), col("window_start_ts").alias("window_start"), col("window_end_ts").alias("window_end"), col("count_val"), 
            col("min_val"), col("max_val"), col("avg_val"), col("stddev_val"), col("window_type"), col("window_duration"), col("slide_duration"),
            col("event_start_ts").alias("event_start"), col("event_end_ts").alias("event_end"), col("source"),
        )
    )

    print("Writing batch to Cassandra...")
    (out.write
        .format("org.apache.spark.sql.cassandra")
        .mode("append")
        .options(table=TABLE, keyspace=KEYSPACE)
        .save()
    )
    print("Batch stored into Cassandra.")


if __name__ == "__main__":
    conf = SparkConf()
    conf.setMaster("local[*]")
    conf.set("spark.cassandra.connection.host", CASSANDRA_HOST)
    conf.set("spark.cassandra.connection.port", CASSANDRA_PORT)
    conf.set("spark.cassandra.output.consistency.level", "LOCAL_ONE")
    conf.set("spark.sql.shuffle.partitions", "1")

    spark = (SparkSession.builder
             .config(conf=conf)
             .appName("CrimeAggregateConsumer")
             .getOrCreate())

    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_URL)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load())

    df = (raw
        .selectExpr("CAST(value AS STRING) as json")
        .select(from_json(col("json"), schema).alias("data"))
        .select("data.*")
    )

    query = (df.writeStream
        .foreachBatch(write_to_cassandra)
        .option("checkpointLocation", CHECKPOINT)
        .outputMode("update")
        .start()
    )

    query.awaitTermination()
