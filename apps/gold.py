"""GOLD : des petites tables qui répondent aux questions métier."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("gold").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.gold")
silver = spark.table("lake.silver.readings")

# Q1 : quelle est la consommation de chaque ville, jour par jour ?
daily_city = (silver
    .groupBy("city", F.to_date("reading_ts").alias("day"))
    .agg(F.round(F.sum("kwh"), 2).alias("total_kwh"),
         F.countDistinct("meter_id").alias("nb_meters"),
         F.countDistinct("reading_ts").alias("nb_slots"),     # 48 = journée complète
         F.sum(F.col("is_anomaly").cast("int")).alias("nb_anomalies")))
daily_city.writeTo("lake.gold.daily_city").createOrReplace()

# Q2 : à quelle heure est le pic, selon le type de client ?
hourly_profile = (silver
    .groupBy("customer_type", F.hour("reading_ts").alias("hour"))
    .agg(F.round(F.avg("kwh"), 3).alias("avg_kwh")))
hourly_profile.writeTo("lake.gold.hourly_profile").createOrReplace()

# Q3 : quels compteurs faut-il inspecter en premier ?
meter_stats = (silver
    .groupBy("meter_id", "city", "customer_type")
    .agg(F.round(F.avg("kwh"), 3).alias("avg_kwh"),
         F.sum(F.col("is_anomaly").cast("int")).alias("nb_anomalies")))
meter_stats.writeTo("lake.gold.meter_stats").createOrReplace()

# Q4 : quelle est la consommation habituelle d'une ville à chaque heure ?
#      (servira de référence pour juger le temps réel)
city_hour = (silver
    .groupBy("city", F.hour("reading_ts").alias("hour"))
    .agg(F.round(F.sum("kwh") / F.countDistinct("reading_ts"), 2).alias("usual_kwh")))
city_hour.writeTo("lake.gold.city_hour").createOrReplace()

print("=== Consommation totale par ville ===")
(spark.table("lake.gold.daily_city").groupBy("city")
      .agg(F.round(F.sum("total_kwh")).alias("total_kwh"),
           F.sum("nb_anomalies").alias("nb_anomalies"))
      .orderBy(F.desc("total_kwh")).show())
print("=== Heure de pic par type de client ===")
(spark.table("lake.gold.hourly_profile").groupBy("customer_type")
      .agg(F.max_by("hour", "avg_kwh").alias("peak_hour"),
           F.max("avg_kwh").alias("avg_kwh")).show())
print("=== 5 compteurs à inspecter ===")
spark.table("lake.gold.meter_stats").orderBy(F.desc("nb_anomalies"), "meter_id").show(5)
spark.stop()
