# Telco Churn – Pipeline Big Data de bout en bout

Projet Big Data (Pr. El Ghali Btihal) : prédiction du churn (départ des clients) d'un opérateur télécom à partir d'un flux de données, sur un cluster distribué simulé avec Docker.

**Dataset** : IBM Telco Customer Churn (public), 7 043 clients, fichier `data/WA_Fn-UseC_-Telco-Customer-Churn.csv`.

## Livrable 1 : cluster et ingestion

![Architecture](docs/architecture.png)

| Couche | Composants | État |
|---|---|---|
| Ingestion | Producteur Python, Kafka 3.8 (KRaft), topic `telco-events` (3 partitions) | Fait |
| Stockage | HDFS : 1 NameNode + 2 DataNodes (réplication 2, volumes séparés) | Fait |
| Calcul | Spark 3.5.3 : 1 master + 2 workers | Fait |
| Restitution | PostgreSQL 15 | Cluster prêt |
| Streaming, ML, dashboard | Spark Structured Streaming, Spark ML | À venir |

## Structure du dépôt

```
data/        jeu de données CSV
infra/       docker-compose.yml et configuration Hadoop
ingestion/   producteur Kafka (producer.py + Dockerfile)
docs/        schéma d'architecture
```

## Prérequis

- Docker Desktop (au moins 6 Go de RAM alloués)
- Git

## Lancement

```bash
cp .env.example .env
docker compose -f infra/docker-compose.yml up -d
docker compose -f infra/docker-compose.yml ps
```

Tous les conteneurs doivent être `Up` : namenode, datanode1, datanode2, spark-master, spark-worker1, spark-worker2, kafka, postgres.

## Interfaces web

| Service | URL |
|---|---|
| HDFS (NameNode) | http://localhost:9870 |
| Spark Master | http://localhost:8080 |

Vérifications : 2 DataNodes vivants dans HDFS, 2 workers ALIVE dans Spark.

## Ingestion Kafka

1. Créer le topic :

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic telco-events --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1
```

2. Lancer le producteur (il rejoue le CSV comme un flux d'événements, chacun avec un `event_id` et un `event_time`) :

```bash
docker compose -f infra/docker-compose.yml --profile ingestion run --rm producer
```

Variables optionnelles : `-e MAX_EVENTS=20` (nombre d'événements) et `-e EVENTS_PER_SEC=5` (débit).

3. Lire des messages pour vérifier :

```bash
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic telco-events --from-beginning --max-messages 10
```

4. Compter les messages par partition :

```bash
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic telco-events
```

## Livrable 2 : stockage, ML, streaming et restitution

| Couche | Composants | État |
|---|---|---|
| Stockage (voie froide) | Archivage Parquet dans HDFS, indicateurs Spark SQL, entraînement Spark ML | Fait |
| Streaming (voie chaude) | Spark Structured Streaming : Kafka → modèle sauvegardé → PostgreSQL | Fait |
| Restitution | PostgreSQL : prédictions, indicateurs batch, métriques des modèles | Fait |
| Tableau de bord | Streamlit / Grafana | À venir (bonus) |

Nouveaux dossiers :

```
streaming/   archive_to_hdfs.py (Kafka -> HDFS) et predict_stream.py (Kafka -> prédiction -> PostgreSQL)
batch/       indicators.py, train_model.py (ML), export_to_postgres.py
```

Prérequis supplémentaires :
- Accès à Internet au premier lancement (Spark télécharge les connecteurs Kafka et PostgreSQL).
- Chaque worker dispose de 1 cœur : une application Spark ne doit pas en réserver plus (`--total-executor-cores 1`). Un job de streaming et un job batch peuvent tourner en même temps, mais pas deux jobs de streaming.
- Spark ML en Python a besoin de numpy. Si `docker exec spark-master python3 -c "import numpy"` échoue, l'installer sur les trois conteneurs Spark (à refaire si les conteneurs sont recréés) :

```bash
docker exec -u root spark-master pip install numpy
docker exec -u root spark-worker1 pip install numpy
docker exec -u root spark-worker2 pip install numpy
```

## Stockage : archivage dans HDFS (voie froide)

`streaming/archive_to_hdfs.py` lit Kafka avec Spark Structured Streaming et écrit en Parquet dans `hdfs://namenode:8020/telco/archive/events` (partitionné par date, avec checkpoint). L'option `--once` traite les messages présents puis s'arrête.

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 --total-executor-cores 1 --executor-memory 512m /workspace/streaming/archive_to_hdfs.py --once
```

Vérifier les fichiers et la réplication (attendu : `Average block replication: 2.0` et `HEALTHY`) :

```bash
docker exec namenode hdfs dfs -ls -R /telco/archive/events
docker exec namenode hdfs fsck /telco/archive/events -files -blocks
```

Pour constituer tout l'historique, lancer le producteur avec `-e MAX_EVENTS=0` (tout le fichier) puis relancer la commande d'archivage : le checkpoint évite de relire les messages déjà traités. Le CSV pouvant être rejoué plusieurs fois, les traitements suivants gardent un seul événement par `customerID`.

## Stockage : indicateurs batch (Spark SQL)

```bash
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 --total-executor-cores 1 --executor-memory 512m /workspace/batch/indicators.py
```

Il lit l'historique HDFS, affiche les indicateurs (taux de churn global, par contrat, par type d'internet, par moyen de paiement, par tranche d'ancienneté) et les sauvegarde dans `hdfs://namenode:8020/telco/indicators/`.

## Stockage : entraînement du modèle (Spark ML)

`batch/train_model.py` lit l'historique HDFS, sépare entraînement (80 %) et test (20 %), puis :

1. évalue une référence simple (toujours « le client reste ») ;
2. entraîne et compare 3 techniques : régression logistique, Random Forest, GBT (poids de classe pour le déséquilibre) ;
3. règle la meilleure technique (validation croisée à 3 plis, critère AUC-PR) ;
4. sauvegarde le modèle final et les métriques dans HDFS.

Toute la préparation (imputation de `TotalCharges`, encodage, assemblage des variables) est dans le `Pipeline` sauvegardé avec le modèle.

```bash
docker exec -d -e PYTHONUNBUFFERED=1 spark-master bash -c "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 --total-executor-cores 1 --executor-memory 800m --driver-memory 1g /workspace/batch/train_model.py > /tmp/train_full.log 2>&1"
```

Compter 1 à 2 heures avec 1 cœur. Suivre l'exécution :

```bash
docker exec spark-master bash -c "grep -v -E 'INFO|WARN|Stage' /tmp/train_full.log | tail -40"
docker exec namenode hdfs dfs -ls /telco/models
```

Sorties : `/telco/models/churn_v1` (modèle final) et `/telco/models/churn_v1_metrics` (tableau comparatif). L'option `--quick` entraîne seulement un Random Forest et sauvegarde dans `churn_dev` (utile pour tester le streaming sans attendre, elle ne remplace pas la comparaison).

Résultats sur le jeu de test (1 434 clients dont 372 churners) :

| Modèle | Précision | Rappel | F1 | AUC-PR |
|---|---|---|---|---|
| Référence (toujours « reste ») | n/a | 0 | 0 | n/a |
| Régression logistique | 0,514 | 0,798 | 0,625 | 0,614 |
| Random Forest | 0,507 | 0,777 | 0,614 | 0,629 |
| GBT | 0,520 | 0,790 | 0,628 | 0,646 |
| GBT réglé (`churn_v1`, maxDepth 3, maxIter 40) | 0,510 | 0,796 | 0,622 | 0,642 |

Matrice de confusion du modèle final : 296 vrais positifs, 778 vrais négatifs, 284 faux positifs, 76 faux négatifs. Le réglage n'améliore pas le test par rapport au GBT de base (écart dans le bruit d'un seul découpage).

## Streaming : prédiction en temps réel (voie chaude)

`streaming/predict_stream.py` charge le modèle sauvegardé au démarrage, lit le topic Kafka, prédit sur chaque nouvel événement et écrit dans la table PostgreSQL `predictions` (micro-batchs toutes les 5 secondes, checkpoint dans HDFS).

1. Créer la table :

```bash
docker exec postgres psql -U churn -d telco -c "CREATE TABLE IF NOT EXISTS predictions (event_id TEXT, customer_id TEXT, event_time TIMESTAMP, processed_at TIMESTAMP, prediction INT, churn_probability DOUBLE PRECISION, actual_churn TEXT, contract TEXT, tenure INT, monthly_charges DOUBLE PRECISION);"
```

2. Lancer le job (remplacer `<mot_de_passe>` par la valeur de `POSTGRES_PASSWORD` dans `.env`) :

```bash
docker exec -e POSTGRES_USER=churn -e POSTGRES_PASSWORD=<mot_de_passe> -e POSTGRES_DB=telco spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.3 --conf spark.jars.ivy=/tmp/.ivy --conf spark.hadoop.dfs.replication=2 --total-executor-cores 1 --executor-memory 512m /workspace/streaming/predict_stream.py --model hdfs://namenode:8020/telco/models/churn_v1 --checkpoint hdfs://namenode:8020/telco/checkpoints/predict_v2
```

Le terminal affiche `Modèle chargé : ...` puis, à chaque micro-batch, `Micro-batch N : X prédictions écrites dans predictions`. L'application `predict-churn-stream` reste dans *Running Applications* (http://localhost:8080).

3. Dans un autre terminal, envoyer des événements (voir « Ingestion Kafka »), puis lire les prédictions :

```bash
docker exec postgres psql -U churn -d telco -c "SELECT customer_id, prediction, ROUND(churn_probability::numeric,3) AS proba, actual_churn, contract FROM predictions ORDER BY processed_at DESC LIMIT 10;"
```

`actual_churn` est le vrai label du CSV rejoué : il n'est pas utilisé par le modèle, il sert seulement à comparer prédiction et réalité.

Règles importantes :
- Un seul job de streaming par checkpoint. Pour arrêter un job, utiliser *(kill)* sur http://localhost:8080 (un `Ctrl+C` après `docker exec` ne suffit pas toujours).
- Pour changer de modèle, utiliser un nouveau `--checkpoint`.

Délai observé : sur 30 événements envoyés à 5 événements par seconde (un seul job), le délai entre l'envoi (`event_time`) et l'écriture en base (`processed_at`) est de 5,3 s en moyenne et 11,2 s au maximum :

```bash
docker exec postgres psql -U churn -d telco -c "SELECT COUNT(*) AS lignes, COUNT(DISTINCT event_id) AS distincts, ROUND(AVG(EXTRACT(EPOCH FROM (processed_at - event_time)))::numeric,1) AS delai_moyen_s, ROUND(MAX(EXTRACT(EPOCH FROM (processed_at - event_time)))::numeric,1) AS delai_max_s FROM predictions;"
```

Vérification de la reprise :
1. Noter `SELECT COUNT(*) FROM predictions;`.
2. Arrêter le job (*kill* sur le port 8080).
3. Envoyer 30 événements pendant l'arrêt : le compte ne change pas.
4. Relancer la même commande (même `--checkpoint`) : le job reprend à l'offset suivant et traite les 30 événements.
5. Le compte doit augmenter de 30 sans doublon (`lignes = distincts`).

## Restitution : indicateurs et métriques dans PostgreSQL

```bash
docker exec -e POSTGRES_USER=churn -e POSTGRES_PASSWORD=<mot_de_passe> -e POSTGRES_DB=telco spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --packages org.postgresql:postgresql:42.7.3 --conf spark.jars.ivy=/tmp/.ivy --total-executor-cores 1 --executor-memory 512m /workspace/batch/export_to_postgres.py
```

Tables créées (remplacées à chaque exécution) : `ind_kpi_global`, `ind_churn_par_contrat`, `ind_churn_par_internet`, `ind_churn_par_paiement`, `ind_churn_par_anciennete`, `model_metrics`.

```bash
docker exec postgres psql -U churn -d telco -c "SELECT * FROM ind_churn_par_contrat;"
docker exec postgres psql -U churn -d telco -c "SELECT modele, f1, auc_pr FROM model_metrics;"
```

## Limites connues

- Le streaming offre une garantie « au moins une fois » : un arrêt brutal entre l'écriture en base et l'écriture du checkpoint peut réécrire un micro-batch (une clé unique sur `event_id` rendrait l'écriture idempotente).
- Chaque worker n'a qu'un cœur : l'entraînement avec réglage est long et le délai de bout en bout est de quelques secondes.
- Le tableau de bord n'est pas encore réalisé.

## Arrêt

```bash
docker compose -f infra/docker-compose.yml down
```

## Validation du cluster

Interface Spark : 2 workers ALIVE, application PythonPi terminée.

![Spark Master](docs/screenshots/spark-master-ui.png)

Interface HDFS : NameNode actif, 2 DataNodes vivants, 0 mort.

![HDFS NameNode](docs/screenshots/hdfs-namenode-ui.png)

## Équipe

Aatae Zahidi,Zineb Mardey,Salma Mimiss.