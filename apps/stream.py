"""STREAMING : Kafka -> Iceberg (bronze) et Kafka -> Cassandra (temps réel)."""
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("stream")
         .config("spark.cassandra.connection.host", "cassandra")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
CHECKPOINTS = "hdfs://namenode:9000/checkpoints"
SCHEMA = "reading_id STRING, meter_id STRING, reading_ts STRING, kwh STRING, voltage STRING"

spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.bronze.readings_stream (
    reading_id STRING, meter_id STRING, reading_ts STRING, kwh STRING, voltage STRING,
    kafka_partition INT, kafka_offset BIGINT, ingested_at TIMESTAMP) USING iceberg""")

# Le topic Kafka est vu comme une table sans fin
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "readings")
       .option("startingOffsets", "earliest")
       .load()
       .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"),
               F.col("partition").alias("kafka_partition"),
               F.col("offset").alias("kafka_offset"),
               F.current_timestamp().alias("ingested_at"))
       .select("e.*", "kafka_partition", "kafka_offset", "ingested_at"))

# --- Requête 1 : archiver le flux brut dans le Lakehouse ---
(raw.writeStream.queryName("bronze").format("iceberg").outputMode("append")
    .trigger(processingTime="60 seconds")
    .option("checkpointLocation", f"{CHECKPOINTS}/bronze")
    .toTable("lake.bronze.readings_stream"))

# --- Nettoyage à la volée : mêmes règles qu'en silver ---
# meter_stats vient du BATCH : il donne la ville et la moyenne de chaque compteur
stats = spark.table("lake.gold.meter_stats").select("meter_id", "city", "customer_type", "avg_kwh")
clean = (raw
         .withColumn("reading_ts", F.to_timestamp("reading_ts"))
         .withColumn("kwh", F.col("kwh").cast("double"))
         .filter("reading_ts IS NOT NULL AND kwh >= 0")
         .withWatermark("reading_ts", "2 hours")          # on attend 2 h (simulées) de retard
         .dropDuplicatesWithinWatermark(["reading_id"])
         .join(F.broadcast(stats), "meter_id"))


def to_cassandra(table):
    def write(batch, batch_id):
        (batch.write.format("org.apache.spark.sql.cassandra")
              .options(keyspace="energie", table=table).mode("append").save())
    return write


# --- Requête 2 : consommation de chaque ville, par demi-heure ---
(clean.groupBy("city", "reading_ts")
      .agg(F.sum("kwh").alias("total_kwh"), F.count("*").alias("nb_readings"))
      .writeStream.queryName("live_city").outputMode("update")
      .trigger(processingTime="10 seconds")
      .option("checkpointLocation", f"{CHECKPOINTS}/live_city")
      .foreachBatch(to_cassandra("live_city")).start())

# --- Requête 3 : alertes de surconsommation ---
(clean.filter("kwh > 4 * avg_kwh")
      .select(F.to_date("reading_ts").alias("day"), "reading_ts", "meter_id",
              "city", "customer_type", "kwh", "avg_kwh")
      .writeStream.queryName("alerts").outputMode("append")
      .trigger(processingTime="10 seconds")
      .option("checkpointLocation", f"{CHECKPOINTS}/alerts")
      .foreachBatch(to_cassandra("alerts")).start())

spark.streams.awaitAnyTermination()
