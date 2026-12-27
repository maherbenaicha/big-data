"""SILVER : typer, dédoublonner, écarter les lignes invalides, enrichir."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("silver").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.silver")

# 0) Historique (batch) + relevés arrivés par Kafka (temps réel), s'il y en a
columns = ["reading_id", "meter_id", "reading_ts", "kwh", "voltage", "ingested_at"]
bronze = spark.table("lake.bronze.readings").select(columns)
if spark.catalog.tableExists("lake.bronze.readings_stream"):
    bronze = bronze.unionByName(spark.table("lake.bronze.readings_stream").select(columns))

# 1) Typage + suppression des doublons (même reading_id = même relevé)
typed = (bronze
         .select("reading_id", "meter_id", "ingested_at",
                 F.to_timestamp("reading_ts").alias("reading_ts"),
                 F.col("kwh").cast("double").alias("kwh"),
                 F.col("voltage").cast("double").alias("voltage"))
         .dropDuplicates(["reading_id"]))

# 2) Contrôle qualité : chaque ligne reçoit un motif de rejet, ou null si elle est bonne
checked = typed.withColumn("reject_reason",
    F.when(F.col("reading_ts").isNull(), "date invalide")
     .when(F.col("kwh").isNull(), "kwh manquant")
     .when(F.col("kwh") < 0, "kwh negatif")).cache()

# Les rejets ne sont pas perdus : ils vont dans une table à part
checked.filter("reject_reason IS NOT NULL").writeTo("lake.silver.rejects").createOrReplace()
valid = checked.filter("reject_reason IS NULL").drop("reject_reason")

# 3) Anomalie : relevé supérieur à 4 fois la moyenne du compteur
averages = valid.groupBy("meter_id").agg(F.avg("kwh").alias("avg_kwh"))

silver = (valid
          .join(F.broadcast(averages), "meter_id")
          .join(F.broadcast(spark.table("lake.bronze.meters")), "meter_id")
          .withColumn("is_anomaly", F.col("kwh") > 4 * F.col("avg_kwh")))

# 4) Partitionnement caché d'Iceberg : un dossier par mois
(silver.writeTo("lake.silver.readings")
       .partitionedBy(F.months("reading_ts"))
       .createOrReplace())

print("silver.readings :", spark.table("lake.silver.readings").count())
spark.table("lake.silver.rejects").groupBy("reject_reason").count().show()
spark.table("lake.silver.readings").groupBy("is_anomaly").count().show()
spark.stop()
