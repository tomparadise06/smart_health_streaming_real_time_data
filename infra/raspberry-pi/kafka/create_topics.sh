#!/bin/sh
# Création des 3 topics (M3) : 3 partitions, rétention 7 jours
cd ~/kafka
for t in health.raw health.clean health.alerts; do
  bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists \
    --topic $t --partitions 3 --replication-factor 1 --config retention.ms=604800000
done
bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
