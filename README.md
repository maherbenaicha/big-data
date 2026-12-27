# Plateforme Lakehouse + Lambda : compteurs électriques

Suivre la consommation électrique par ville et détecter les surconsommations en temps réel.

    BATCH : CSV -> HDFS -> Spark -> Iceberg (Bronze, Silver, Gold) -> Cassandra -> Dashboard
    SPEED : Simulateur -> Kafka -> Spark Streaming -> Cassandra -> Dashboard
                                        \-> Iceberg Bronze (repris par le batch)

Prérequis : Docker Desktop (8 Go de RAM), Python 3. Fermer les autres conteneurs.

## Premier lancement

```powershell
# 1. Données (141 Mo) et infrastructure
python apps/generate_history.py
docker compose up -d --build namenode datanode postgres hive-metastore spark-master spark-worker kafka cassandra
docker compose ps        # attendre que cassandra soit "healthy" (1 à 2 minutes)

# 2. HDFS, topic Kafka, tables Cassandra
docker compose exec namenode hdfs dfsadmin -safemode wait
docker compose exec namenode hdfs dfs -mkdir -p /raw
docker compose exec namenode hdfs dfs -put -f /data/readings.csv /raw/
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic readings --partitions 3 --replication-factor 1
docker compose exec cassandra cqlsh -f /sql/schema.cql

# 3. Batch : bronze, puis silver + gold + qualité + publication
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/apps/bronze.py
docker compose exec spark-master bash /opt/apps/run_batch.sh

# 4. Temps réel et tableau de bord
docker compose up -d
```

## Utilisation

| Action | Commande |
|---|---|
| Démarrer | `docker compose up -d` |
| Recalculer le batch (intègre le flux) | `docker compose exec spark-master bash /opt/apps/run_batch.sh` |
| Arrêter sans perdre les données | `docker compose stop` |

| Interface | Adresse |
|---|---|
| Tableau de bord | http://localhost:8501 |
| HDFS | http://localhost:9870 |
| Spark (cluster) | http://localhost:8090 |
| Spark Streaming | http://localhost:4041/StreamingQuery |

Après un démarrage, le tableau de bord met 1 à 2 minutes à recevoir ses premières données.
