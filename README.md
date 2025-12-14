# Log Analytics - Big Data Pipeline Project

Pipeline de traitement de logs en temps réel utilisant Hadoop, Kafka, Spark, Hive et Superset.

## 🚀 Démarrage Rapide

### 1. Démarrer l'environnement
```bash
docker-compose up -d
```

### 2. Vérifier que tout fonctionne
```bash
# Vérification complète (recommandé)
./verification.sh

# Ou vérification rapide
bash scripts/quick_check.sh
```

### 3. Initialiser HDFS et Kafka
```bash
# Créer les répertoires HDFS
bash config/hdfs/create_hdfs_dirs.sh

# Créer les topics Kafka
bash config/kafka/create_topics.sh

# Créer les tables Hive
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -p "" -f /opt/spark-apps/scripts/setup_hive_tables.sql
```

## 📋 Architecture

```
Logs → Kafka (raw-logs) → Spark Streaming → Kafka (parsed-logs) → 
Spark Enrichment → Kafka (enriched-logs) → Spark Aggregation → 
HDFS (Parquet) + Kafka (aggregated-logs) → Hive → Superset
```

## 🛠️ Composants

- **Hadoop HDFS**: Stockage distribué
- **Kafka**: Streaming de données
- **Spark**: Traitement en temps réel
- **Hive**: Data Warehouse
- **Superset**: Visualisation

## 📖 Documentation

- **[Guide de Vérification](VERIFICATION_GUIDE.md)**: Comment vérifier tous les livrables (Jour 1-10)
- **[Script de Vérification](verification.sh)**: Vérification automatique complète

## 🔗 URLs d'Accès

- Spark Master UI: http://localhost:8080
- Hadoop NameNode: http://localhost:9870
- YARN ResourceManager: http://localhost:8088
- Superset: http://localhost:5000

## 📝 Structure du Projet

```
log-analytics/
├── config/          # Configurations (HDFS, Kafka, Hive, Spark, Superset)
├── scripts/         # Scripts Spark et utilitaires
├── logs/            # Fichiers de logs
├── drivers/         # Drivers JDBC
└── docker-compose.yml
```

## 🧪 Tests

```bash
# Générer des logs de test
python logs/fake_logs_generator.py

# Envoyer des logs à Kafka
python scripts/producer/kafka_producer.py

# Lancer le pipeline Spark
docker exec spark-master spark-submit /opt/spark-apps/scripts/pyspark/spark_streaming_categorize.py
```

## 📚 Ressources

Voir [VERIFICATION_GUIDE.md](VERIFICATION_GUIDE.md) pour:
- Checklist complète par jour
- Commandes de vérification manuelle
- Guide de dépannage
- Exemples de requêtes SQL

