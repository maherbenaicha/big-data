"""SERVICE : publier les tables Gold dans Cassandra pour le tableau de bord."""
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("serve")
         .config("spark.cassandra.connection.host", "cassandra")
         .getOrCreate())

for table in ["daily_city", "city_hour"]:
    df = spark.table(f"lake.gold.{table}")
    (df.write.format("org.apache.spark.sql.cassandra")
       .options(keyspace="energie", table=table).mode("append").save())
    print(f"{table} : {df.count()} lignes publiées")
spark.stop()
