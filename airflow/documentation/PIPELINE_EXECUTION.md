# 🔄 Pipeline d'Exécution des DAGs - Log Analytics

## 📋 Vue d'Ensemble

Ce document décrit le pipeline complet d'exécution des DAGs Airflow pour le projet Log Analytics, incluant l'ordre d'exécution, les dépendances, et le flux de données.

---

## 🎯 Pipeline Complet

```
┌─────────────────────────────────────────────────────────────────┐
│                    PIPELINE LOG ANALYTICS                       │
└─────────────────────────────────────────────────────────────────┘

1. INITIALISATION (Une fois)
   └─> hive_setup
       ├─> Crée la base log_analytics
       ├─> Crée la table raw_logs
       ├─> Crée la table clean_logs
       └─> Crée la table aggregated_metrics

2. INGESTION QUOTIDIENNE (Tous les jours)
   └─> logs_ingestion_to_hive
       ├─> ingest_raw_logs_to_hdfs
       │   └─> Copie logs locaux → HDFS (/logs/raw)
       ├─> create_raw_logs_table
       │   └─> Crée/rafraîchit la table Hive raw_logs
       ├─> add_raw_partition
       │   └─> Ajoute la partition pour la date du jour
       └─> repair_raw_table
           └─> Répare la table pour découvrir les partitions

3. TRANSFORMATION (Optionnel - via Spark Streaming)
   └─> Scripts Spark Streaming (exécutés séparément)
       ├─> spark_streaming_categorize.py
       │   └─> Transforme raw_logs → clean_logs (via Kafka)
       └─> Données écrites dans /logs/processed (HDFS)

4. RAFRAÎCHISSEMENT PARTITIONS (Tous les jours)
   └─> refresh_hive_partitions
       └─> refresh_clean_logs_partitions
           └─> MSCK REPAIR TABLE clean_logs

5. AGRÉGATIONS QUOTIDIENNES (Tous les jours à 01:00)
   └─> daily_log_aggregations
       └─> run_daily_aggregation
           └─> Exécute spark_batch_aggregation.py
               ├─> Lit depuis clean_logs (Hive) ou enriched-logs (Kafka)
               ├─> Calcule les agrégations
               └─> Écrit dans /lake/aggregated_metrics (HDFS)

6. MAINTENANCE (En continu)
   ├─> health_check (Toutes les heures)
   │   └─> Vérifie l'état de tous les services
   └─> data_retention (Hebdomadaire)
       └─> Nettoie les données anciennes (> 30 jours)
```

---

## 📅 Planning d'Exécution

### Initialisation (Une seule fois)

| DAG | Fréquence | Heure | Description |
|-----|-----------|-------|-------------|
| `hive_setup` | Manuel | - | Initialise la base de données et les tables Hive |

### Pipeline Quotidien

| DAG | Fréquence | Heure | Dépendances |
|-----|-----------|-------|-------------|
| `logs_ingestion_to_hive` | Quotidien | 00:00 | Aucune (après hive_setup) |
| `refresh_hive_partitions` | Quotidien | 00:30 | Après logs_ingestion_to_hive |
| `daily_log_aggregations` | Quotidien | 01:00 | Après refresh_hive_partitions |

### Maintenance

| DAG | Fréquence | Heure | Description |
|-----|-----------|-------|-------------|
| `health_check` | Toutes les heures | :00 | Vérification de santé |
| `data_retention` | Hebdomadaire | Dimanche 02:00 | Nettoyage des données |

---

## 🔄 Flux de Données Détaillé

### Étape 1: Ingestion (logs_ingestion_to_hive)

```
Fichiers locaux (/logs/system.log)
    ↓
[ingest_raw_logs_to_hdfs]
    ↓
HDFS: /logs/raw/year=YYYY/month=MM/day=DD/hour=00/
    ↓
[create_raw_logs_table]
    ↓
Hive: log_analytics.raw_logs (table externe)
    ↓
[add_raw_partition]
    ↓
Partition ajoutée pour la date du jour
    ↓
[repair_raw_table]
    ↓
Partitions découvertes et synchronisées
```

**Résultat**: Logs bruts disponibles dans Hive table `raw_logs`

---

### Étape 2: Transformation (Spark Streaming - Optionnel)

```
Kafka: raw-logs topic
    ↓
[spark_streaming_categorize.py]
    ↓
Transformation + Catégorisation
    ↓
HDFS: /logs/processed/year=YYYY/month=MM/day=DD/
Kafka: parsed-logs topic
    ↓
(Enrichissement optionnel)
    ↓
Kafka: enriched-logs topic
HDFS: /logs/processed (Parquet)
```

**Résultat**: Logs transformés et catégorisés disponibles dans HDFS et Kafka

---

### Étape 3: Rafraîchissement Partitions (refresh_hive_partitions)

```
HDFS: /logs/processed/ (nouvelles partitions)
    ↓
[refresh_clean_logs_partitions]
    ↓
MSCK REPAIR TABLE clean_logs
    ↓
Hive: log_analytics.clean_logs (partitions découvertes)
```

**Résultat**: Partitions synchronisées entre HDFS et Hive

---

### Étape 4: Agrégations (daily_log_aggregations)

```
Option A: Depuis Hive
    ↓
Hive: log_analytics.clean_logs
    ↓
[spark_batch_aggregation.py]
    ↓
Agrégations:
  - Errors per minute by service
  - Requests per minute by service
  - Top 10 endpoints per 5-minute window
    ↓
HDFS: /lake/aggregated_metrics/year=YYYY/month=MM/day=DD/
Kafka: aggregated-logs topic (optionnel)
```

**Option B: Depuis Kafka**
```
Kafka: enriched-logs topic
    ↓
[spark_batch_aggregation.py]
    ↓
(Même processus d'agrégation)
```

**Résultat**: Métriques agrégées disponibles dans HDFS et Kafka

---

## 🔗 Dépendances entre DAGs

### Dépendances Temporelles (Recommandées)

```
hive_setup (une fois)
    ↓
logs_ingestion_to_hive (quotidien 00:00)
    ↓
refresh_hive_partitions (quotidien 00:30)
    ↓
daily_log_aggregations (quotidien 01:00)
```

### Dépendances de Données

| DAG | Nécessite | Source |
|-----|-----------|--------|
| `logs_ingestion_to_hive` | Fichiers logs locaux | `/logs/system.log` |
| `refresh_hive_partitions` | Données dans `/logs/processed` | HDFS |
| `daily_log_aggregations` | Données dans `clean_logs` | Hive ou Kafka `enriched-logs` |

---

## 📊 Tables Hive et Chemins HDFS

### Tables Hive

| Table | Base | Description | Partitions |
|-------|------|-------------|------------|
| `raw_logs` | `log_analytics` | Logs bruts | year, month, day, hour |
| `clean_logs` | `log_analytics` | Logs transformés | year, month_part, day |
| `aggregated_metrics` | `log_analytics` | Métriques agrégées | year, month, day |

### Chemins HDFS

| Chemin | Description | Format |
|--------|-------------|--------|
| `/logs/raw/` | Logs bruts | TEXTFILE |
| `/logs/processed/` | Logs transformés | PARQUET |
| `/lake/aggregated_metrics/` | Métriques agrégées | PARQUET |

---

## ⚙️ Configuration Requise

### Avant le Premier Exécution

1. ✅ **Connexion Hive dans Airflow UI**
   - Conn Id: `hive_default`
   - Type: Hive Server 2 Thrift
   - Host: `hive-server`
   - Port: `10000`

2. ✅ **Exécuter `hive_setup` une fois**
   - Crée la base et les tables

3. ✅ **Répertoires HDFS créés**
   - `/logs/raw`
   - `/logs/processed`
   - `/lake/aggregated_metrics`

### Pour Chaque Exécution Quotidienne

1. ✅ **Fichiers logs disponibles**
   - `/logs/system.log` dans le container namenode

2. ✅ **Services démarrés**
   - HDFS (namenode, datanode)
   - Hive (metastore, server)
   - Spark (master, worker)
   - Kafka (optionnel pour streaming)

---

## 🎯 Ordre d'Exécution Recommandé

### Premier Démarrage

```bash
# 1. Démarrer tous les services
docker-compose up -d

# 2. Initialiser HDFS
docker exec namenode hdfs dfs -mkdir -p /logs/raw /logs/processed /lake/aggregated_metrics

# 3. Configurer Airflow UI
# - Créer la connexion hive_default

# 4. Exécuter l'initialisation
# - Dans Airflow UI, déclencher hive_setup

# 5. Vérifier
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -e "SHOW DATABASES;"
```

### Exécution Quotidienne (Automatique)

Les DAGs s'exécutent automatiquement selon leur planning:

1. **00:00** - `logs_ingestion_to_hive` démarre
2. **00:30** - `refresh_hive_partitions` démarre (après ingestion)
3. **01:00** - `daily_log_aggregations` démarre (après rafraîchissement)

### Exécution Manuelle

Pour tester ou exécuter manuellement:

```bash
# Dans Airflow UI:
# 1. Aller dans DAGs
# 2. Activer le DAG souhaité
# 3. Cliquer sur "Trigger DAG"
```

---

## 🔍 Monitoring et Vérification

### Vérifier l'Exécution des DAGs

1. **Airflow UI**: http://localhost:8081
   - Voir l'état de tous les DAGs
   - Vérifier les logs d'exécution
   - Voir les dépendances

### Vérifier les Données

```bash
# Vérifier HDFS
docker exec namenode hdfs dfs -ls -R /logs
docker exec namenode hdfs dfs -ls -R /lake

# Vérifier Hive
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -e "
USE log_analytics;
SHOW TABLES;
SHOW PARTITIONS raw_logs;
SELECT COUNT(*) FROM raw_logs;
"

# Vérifier Spark
# Accéder à http://localhost:8080
```

---

## 🐛 Gestion des Erreurs

### Si un DAG échoue

1. **Vérifier les logs** dans Airflow UI
2. **Vérifier les services** (health_check DAG)
3. **Réessayer manuellement** (Trigger DAG)
4. **Vérifier les dépendances** (données disponibles?)

### Erreurs Communes

| Erreur | Cause | Solution |
|--------|-------|----------|
| Connexion Hive échouée | Connexion non configurée | Configurer `hive_default` dans Airflow UI |
| Fichier non trouvé | Logs absents | Créer `/logs/system.log` |
| Partition non trouvée | Table non initialisée | Exécuter `hive_setup` |
| Script Spark non trouvé | Chemin incorrect | Vérifier le montage des volumes |

---

## 📈 Optimisations Futures

### Dépendances Explicites entre DAGs

Utiliser `ExternalTaskSensor` pour créer des dépendances:

```python
from airflow.sensors.external_task import ExternalTaskSensor

wait_for_ingestion = ExternalTaskSensor(
    task_id='wait_for_ingestion',
    external_dag_id='logs_ingestion_to_hive',
    external_task_id='repair_raw_table',
    timeout=3600
)
```

### Alertes et Notifications

Configurer des alertes pour:
- Échecs de DAGs
- Données manquantes
- Services indisponibles

### Performance

- Optimiser les partitions Hive
- Ajuster les ressources Spark
- Configurer les pools Airflow

---

## 📚 Documentation Complémentaire

- **GUIDE_DEMARRAGE.md**: Guide de démarrage détaillé
- **REVUE_FINALE_DAGS.md**: Revue technique des DAGs

---

**Dernière mise à jour**: 2024  
**Version**: 1.0

