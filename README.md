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