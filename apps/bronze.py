"""BRONZE : copier les sources telles quelles, sans rien corriger."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("bronze").getOrCreate()
spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.bronze")

# 1) Relevés : CSV dans HDFS. Tout reste en texte : on typera en Silver.
readings = (spark.read
            .option("header", True)
            .csv("hdfs://namenode:9000/raw/readings.csv")
            .withColumn("source_file", F.input_file_name())
            .withColumn("ingested_at", F.current_timestamp()))
readings.writeTo("lake.bronze.readings").createOrReplace()

# 2) Référentiel des compteurs : PostgreSQL via JDBC (le rôle de Sqoop au TP2)
meters = (spark.read.format("jdbc")
          .option("url", "jdbc:postgresql://postgres:5432/energie")
          .option("driver", "org.postgresql.Driver")
          .option("dbtable", "meters")
          .option("user", "energie")
          .option("password", "energie")
          .load())
meters.writeTo("lake.bronze.meters").createOrReplace()

print("bronze.readings :", spark.table("lake.bronze.readings").count())
print("bronze.meters   :", spark.table("lake.bronze.meters").count())
spark.stop()
