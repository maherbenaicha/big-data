#!/bin/bash
# Recalcul complet de la couche batch. S'arrête à la première erreur :
# si la qualité échoue, rien n'est publié dans Cassandra.
for job in silver gold quality serve; do
  start=$SECONDS
  echo "--- $job"
  if ! /opt/spark/bin/spark-submit /opt/apps/$job.py 2>/tmp/$job.log; then
    echo "ECHEC de $job :"; tail -30 /tmp/$job.log; exit 1
  fi
  echo "($job : $((SECONDS - start)) s)"
done
echo "Batch terminé"
