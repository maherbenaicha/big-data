"""QUALITÉ : vérifier que rien n'est perdu ni faux. Échoue si un test échoue."""
import sys
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("quality").getOrCreate()
silver = spark.table("lake.silver.readings").cache()
rejects = spark.table("lake.silver.rejects")

bronze = spark.table("lake.bronze.readings").select("reading_id")
if spark.catalog.tableExists("lake.bronze.readings_stream"):
    # Le flux continue pendant le batch : on ne compte que ce que silver a pu voir
    last_seen = silver.agg(F.max("ingested_at")).first()[0]
    bronze = bronze.unionByName(spark.table("lake.bronze.readings_stream")
                                .filter(F.col("ingested_at") <= F.lit(last_seen))
                                .select("reading_id"))

nb_silver = silver.count()
nb_unique = bronze.select("reading_id").distinct().count()
kwh_silver = silver.agg(F.sum("kwh")).first()[0]
kwh_gold = spark.table("lake.gold.daily_city").agg(F.sum("total_kwh")).first()[0]

tests = {
    "Aucun relevé perdu (uniques = silver + rejets)": nb_unique == nb_silver + rejects.count(),
    "Aucun doublon en silver": silver.select("reading_id").distinct().count() == nb_silver,
    "Aucun kWh vide ou négatif": silver.filter("kwh IS NULL OR kwh < 0").count() == 0,
    "Chaque relevé a une ville": silver.filter("city IS NULL").count() == 0,
    "Total kWh identique en silver et en gold": abs(kwh_silver - kwh_gold) < 10,
}
for name, ok in tests.items():
    print("OK    " if ok else "ECHEC ", name)
spark.stop()
sys.exit(0 if all(tests.values()) else 1)
