# 🚀 Guide de Démarrage - Projet Log Analytics avec Airflow

## 📋 Vue d'Ensemble

Ce guide vous accompagne étape par étape pour démarrer le projet avec tous les DAGs Airflow configurés et fonctionnels.

---

## 🎯 Prérequis

- Docker et Docker Compose installés
- Au moins 8GB de RAM disponible
- Ports disponibles: 8081 (Airflow), 9870 (HDFS), 10000 (Hive), 8080 (Spark), 5000 (Superset)

---

## 📦 ÉTAPE 1: Démarrer l'Infrastructure

### 1.1 Démarrer tous les services

```bash
# Depuis le répertoire racine du projet
docker-compose up -d
```

**Attendre 2-3 minutes** pour que tous les services démarrent complètement.

### 1.2 Vérifier que tous les services sont démarrés

```bash
# Vérifier l'état des containers
docker-compose ps

# Vous devriez voir tous les services en "Up" ou "healthy"
```

**Services attendus:**
- ✅ zookeeper
- ✅ kafka
- ✅ namenode, datanode
- ✅ resourcemanager, nodemanager, historyserver
- ✅ hive-metastore-postgresql, hive-metastore, hive-server
- ✅ spark-master, spark-worker
- ✅ airflow-postgres, airflow-webserver, airflow-scheduler
- ✅ superset (optionnel)

---

## 📁 ÉTAPE 2: Initialiser HDFS

### 2.1 Créer les répertoires HDFS nécessaires

```bash
# Créer les répertoires de base
docker exec namenode hdfs dfs -mkdir -p /logs/raw
docker exec namenode hdfs dfs -mkdir -p /logs/processed
docker exec namenode hdfs dfs -mkdir -p /lake/aggregated_metrics
docker exec namenode hdfs dfs -mkdir -p /tmp/spark-checkpoint

# Définir les permissions
docker exec namenode hdfs dfs -chmod -R 777 /logs /lake /tmp

# Vérifier
docker exec namenode hdfs dfs -ls -R /logs
```

**Ou utiliser le script existant:**
```bash
bash config/hdfs/create_hdfs_dirs.sh
```

---

## 🗄️ ÉTAPE 3: Configurer Airflow UI

### 3.1 Accéder à l'interface Airflow

1. Ouvrir votre navigateur: **http://localhost:8081**
2. Par défaut, pas de login requis (ou admin/admin)

### 3.2 Configurer la Connexion Hive (OBLIGATOIRE)

1. Dans l'interface Airflow, aller dans **Admin → Connections**
2. Cliquer sur **`hive_default`** (ou créer si n'existe pas)
3. Remplir les paramètres suivants:

```
Conn Id: hive_default
Conn Type: Hive Server 2 Thrift
Host: hive-server
Schema: log_analytics
Port: 10000
Login: root
Password: (laisser vide) ana dert hive
Extra: (laisser vide) hive
```

4. Cliquer sur **"Test"** pour vérifier la connexion
5. Si le test réussit, cliquer sur **"Save"**

**⚠️ IMPORTANT**: Cette étape est **OBLIGATOIRE** pour que les DAGs Hive fonctionnent.

---

## 🗃️ ÉTAPE 4: Initialiser Hive (Première Exécution)

### 4.1 Exécuter le DAG d'Initialisation

1. Dans Airflow UI, aller dans **DAGs**
2. Trouver le DAG **`hive_setup`**
3. Activer le DAG (toggle à droite)
4. Cliquer sur le DAG pour ouvrir les détails
5. Cliquer sur **"Trigger DAG"** (icône play)
6. Sélectionner **"Trigger DAG"** dans le menu

### 4.2 Vérifier l'Exécution

1. Cliquer sur le DAG `hive_setup`
2. Aller dans l'onglet **"Graph View"**
3. Vérifier que toutes les tâches passent au vert (succès)

**Tâches attendues:**
- ✅ `create_log_analytics_database`
- ✅ `create_raw_logs_table`
- ✅ `create_clean_logs_table`
- ✅ `create_aggregated_metrics_table`

### 4.3 Vérifier que la Base et les Tables sont Créées

```bash
# Se connecter à Hive
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root

# Dans Beeline, exécuter:
SHOW DATABASES;
USE log_analytics;
SHOW TABLES;
DESCRIBE raw_logs;
DESCRIBE clean_logs;
DESCRIBE aggregated_metrics;

# Quitter Beeline
!quit
```

---

## 📊 ÉTAPE 5: Vérifier les DAGs Disponibles

Dans Airflow UI, vous devriez voir **6 DAGs**:

1. ✅ **`hive_setup`** - Initialisation (exécuter une fois)
2. ✅ **`logs_ingestion_to_hive`** - Ingestion quotidienne
3. ✅ **`refresh_hive_partitions`** - Rafraîchissement partitions
4. ✅ **`daily_log_aggregations`** - Agrégations quotidiennes
5. ✅ **`health_check`** - Monitoring (toutes les heures)
6. ✅ **`data_retention`** - Nettoyage (hebdomadaire)

---

## 🧪 ÉTAPE 6: Tester les DAGs

### 6.1 Test du DAG d'Ingestion

1. Activer le DAG **`logs_ingestion_to_hive`**
2. Créer un fichier de log de test:

```bash
# Créer un fichier de log de test
echo "2024-01-15 10:00:00 INFO component1 1234 Test log message 200 template1" > logs/system.log
```

3. Dans Airflow, déclencher manuellement le DAG `logs_ingestion_to_hive`
4. Vérifier l'exécution dans **Graph View**

### 6.2 Vérifier les Données dans HDFS

```bash
# Vérifier que les logs sont dans HDFS
docker exec namenode hdfs dfs -ls -R /logs/raw

# Vérifier le contenu
docker exec namenode hdfs dfs -cat /logs/raw/year=*/month=*/day=*/hour=00/system.log | head -5
```

### 6.3 Vérifier les Données dans Hive

```bash
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root -e "
USE log_analytics;
SHOW PARTITIONS raw_logs;
SELECT COUNT(*) FROM raw_logs;
SELECT * FROM raw_logs LIMIT 5;
"
```

---

## 🔄 ÉTAPE 7: Pipeline Complet (Ordre d'Exécution)

### Ordre Recommandé pour un Pipeline Complet:

1. **`hive_setup`** (une seule fois) ✅
2. **`logs_ingestion_to_hive`** (quotidien) - Ingère les logs bruts
3. **`refresh_hive_partitions`** (quotidien) - Rafraîchit les partitions
4. **`daily_log_aggregations`** (quotidien à 01:00) - Calcule les agrégations

### DAGs de Maintenance:

- **`health_check`** (toutes les heures) - Vérifie l'état des services
- **`data_retention`** (hebdomadaire) - Nettoie les données anciennes

---

## 🐛 Dépannage

### Problème: DAGs n'apparaissent pas dans Airflow

**Solution:**
```bash
# Vérifier que les DAGs sont montés
docker exec airflow-scheduler ls -la /opt/airflow/dags

# Redémarrer le scheduler
docker-compose restart airflow-scheduler
```

### Problème: Erreur de connexion Hive

**Solution:**
1. Vérifier que `hive-server` est démarré: `docker ps | grep hive-server`
2. Tester la connexion manuellement:
```bash
docker exec hive-server beeline -u jdbc:hive2://localhost:10000 -n root
```
3. Vérifier la connexion dans Airflow UI (Admin → Connections)

### Problème: Erreur Docker exec dans les DAGs

**Solution:**
```bash
# Vérifier que le socket Docker est monté
docker exec airflow-scheduler ls -la /var/run/docker.sock

# Si absent, vérifier docker-compose.yml
# Doit contenir: - /var/run/docker.sock:/var/run/docker.sock
```


## 📈 Monitoring

### URLs Utiles

- **Airflow UI**: http://localhost:8081
- **HDFS NameNode**: http://localhost:9870
- **Spark Master**: http://localhost:8080
- **YARN ResourceManager**: http://localhost:8088
- **Superset**: http://localhost:5000

### Vérifier l'État des Services

```bash
# État des containers
docker-compose ps

# Logs Airflow
docker-compose logs airflow-scheduler | tail -50
docker-compose logs airflow-webserver | tail -50

# Logs Hive
docker-compose logs hive-server | tail -50

# Logs Spark
docker-compose logs spark-master | tail -50
```

---

## ✅ Checklist de Vérification

Avant de considérer le projet comme opérationnel:

- [ ] Tous les services Docker sont démarrés
- [ ] Connexion Hive configurée dans Airflow UI
- [ ] DAG `hive_setup` exécuté avec succès
- [ ] Base `log_analytics` créée
- [ ] Tables Hive créées (raw_logs, clean_logs, aggregated_metrics)
- [ ] Répertoires HDFS créés
- [ ] Tous les DAGs apparaissent dans Airflow UI
- [ ] DAG `logs_ingestion_to_hive` testé avec succès
- [ ] Données visibles dans HDFS
- [ ] Données visibles dans Hive

---

## 🎓 Prochaines Étapes

Une fois le projet démarré:

1. **Générer des logs de test**:
   ```bash
   python logs/fake_logs_generator.py
   ```

2. **Configurer les dépendances entre DAGs** (optionnel):
   - Utiliser `ExternalTaskSensor` pour créer des dépendances
   - Exemple: `daily_log_aggregations` attend `logs_ingestion_to_hive`

3. **Configurer les alertes** (optionnel):
   - Email notifications dans Airflow
   - Slack/Teams integrations

4. **Optimiser les performances**:
   - Ajuster les ressources Spark
   - Configurer les pools Airflow
   - Optimiser les partitions Hive

---

## 📚 Documentation Complémentaire

- **VERIFICATION_COMPLETE.md**: Détails complets sur tous les DAGs
- **README.md**: Documentation générale du projet
- **Airflow Documentation**: https://airflow.apache.org/docs/

---

**Bon démarrage ! 🚀**

