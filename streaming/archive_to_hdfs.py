"""Voie froide : Kafka -> HDFS (Parquet) avec Spark Structured Streaming."""
import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC = "telco-events"
HDFS = "hdfs://namenode:8020"
OUTPUT = f"{HDFS}/telco/archive/events"
CHECKPOINT = f"{HDFS}/telco/checkpoints/archive"

parser = argparse.ArgumentParser()
parser.add_argument("--once", action="store_true",
                    help="traite les messages déjà présents puis s'arrête")
args = parser.parse_args()

# Schéma d'un événement (identique à celui du producteur)
schema = StructType([
    StructField("customerID", StringType()),
    StructField("gender", StringType()),
    StructField("SeniorCitizen", IntegerType()),
    StructField("Partner", StringType()),
    StructField("Dependents", StringType()),
    StructField("tenure", IntegerType()),
    StructField("PhoneService", StringType()),
    StructField("MultipleLines", StringType()),
    StructField("InternetService", StringType()),
    StructField("OnlineSecurity", StringType()),
    StructField("OnlineBackup", StringType()),
    StructField("DeviceProtection", StringType()),
    StructField("TechSupport", StringType()),
    StructField("StreamingTV", StringType()),
    StructField("StreamingMovies", StringType()),
    StructField("Contract", StringType()),
    StructField("PaperlessBilling", StringType()),
    StructField("PaymentMethod", StringType()),
    StructField("MonthlyCharges", DoubleType()),
    StructField("TotalCharges", DoubleType()),
    StructField("Churn", StringType()),
    StructField("event_id", StringType()),
    StructField("event_time", StringType()),
])

spark = SparkSession.builder.appName("archive-kafka-to-hdfs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Source : topic Kafka
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .load())

# JSON -> colonnes, plus les métadonnées Kafka utiles pour la traçabilité
events = (raw
          .select(F.from_json(F.col("value").cast("string"), schema).alias("e"),
                  F.col("partition").alias("kafka_partition"),
                  F.col("offset").alias("kafka_offset"))
          .select("e.*", "kafka_partition", "kafka_offset")
          .withColumn("event_time", F.to_timestamp("event_time"))
          .withColumn("event_date", F.to_date("event_time")))

# Destination : Parquet dans HDFS, partitionné par date, avec checkpoint
writer = (events.writeStream.format("parquet")
          .option("path", OUTPUT)
          .option("checkpointLocation", CHECKPOINT)
          .partitionBy("event_date")
          .outputMode("append"))

if args.once:
    query = writer.trigger(availableNow=True).start()
else:
    query = writer.trigger(processingTime="10 seconds").start()

query.awaitTermination()