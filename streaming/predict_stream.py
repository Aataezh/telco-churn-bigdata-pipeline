"""Voie chaude : Kafka -> prédiction du churn (modèle Spark ML sauvegardé) -> PostgreSQL.

Le modèle est un PipelineModel : il contient déjà toute la préparation
(imputation, encodage, assemblage), on lui donne donc les événements bruts.
"""
import argparse
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

# Probabilité de churn = 2e valeur du vecteur 'probability' (classe 1).
# UDF simple : pyspark.ml.functions.vector_to_array exige pandas, absent de l'image Spark.
churn_proba = F.udf(lambda v: float(v[1]), DoubleType())
from pyspark.ml import PipelineModel

HDFS = "hdfs://namenode:8020"

parser = argparse.ArgumentParser()
parser.add_argument("--model", default=f"{HDFS}/telco/models/churn_dev",
                    help="chemin du PipelineModel (churn_dev en test, churn_v1 pour la version finale)")
parser.add_argument("--topic", default="telco-events")
parser.add_argument("--kafka", default="kafka:9092")
parser.add_argument("--checkpoint", default=f"{HDFS}/telco/checkpoints/predict")
parser.add_argument("--table", default="predictions")
parser.add_argument("--starting-offsets", default="latest",
                    help="latest = seulement les nouveaux événements ; earliest = tout rejouer")
args = parser.parse_args()

PG_USER = os.environ.get("POSTGRES_USER", "churn")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "change_me")
PG_DB = os.environ.get("POSTGRES_DB", "telco")
JDBC_URL = f"jdbc:postgresql://postgres:5432/{PG_DB}"

# Schéma d'un événement (identique à celui du producteur)
schema = StructType([
    StructField("customerID", StringType()), StructField("gender", StringType()),
    StructField("SeniorCitizen", IntegerType()), StructField("Partner", StringType()),
    StructField("Dependents", StringType()), StructField("tenure", IntegerType()),
    StructField("PhoneService", StringType()), StructField("MultipleLines", StringType()),
    StructField("InternetService", StringType()), StructField("OnlineSecurity", StringType()),
    StructField("OnlineBackup", StringType()), StructField("DeviceProtection", StringType()),
    StructField("TechSupport", StringType()), StructField("StreamingTV", StringType()),
    StructField("StreamingMovies", StringType()), StructField("Contract", StringType()),
    StructField("PaperlessBilling", StringType()), StructField("PaymentMethod", StringType()),
    StructField("MonthlyCharges", DoubleType()), StructField("TotalCharges", DoubleType()),
    StructField("Churn", StringType()), StructField("event_id", StringType()),
    StructField("event_time", StringType()),
])


def parse(raw):
    """Messages Kafka -> colonnes (mêmes types qu'à l'entraînement)."""
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("e"))
            .select("e.*")
            .withColumn("SeniorCitizen", F.col("SeniorCitizen").cast("double"))
            .withColumn("tenure", F.col("tenure").cast("double"))
            .withColumn("event_time", F.to_timestamp("event_time")))


def to_output(pred):
    """Colonnes à stocker. 'Churn' (vrai label du CSV rejoué) n'est PAS une variable du modèle :
    on le garde seulement à côté pour comparer prédiction et réalité."""
    return pred.select(
        F.col("event_id"),
        F.col("customerID").alias("customer_id"),
        F.col("event_time"),
        F.current_timestamp().alias("processed_at"),
        F.col("prediction").cast("int").alias("prediction"),
        churn_proba(F.col("probability")).alias("churn_probability"),
        F.col("Churn").alias("actual_churn"),
        F.col("Contract").alias("contract"),
        F.col("tenure").cast("int").alias("tenure"),
        F.col("MonthlyCharges").alias("monthly_charges"))


if __name__ == "__main__":
    spark = SparkSession.builder.appName("predict-churn-stream").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # Le modèle est chargé UNE fois, au démarrage
    model = PipelineModel.load(args.model)
    print(f"Modèle chargé : {args.model}", flush=True)

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.kafka)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)   # ignoré après un redémarrage : le checkpoint prime
           .option("maxOffsetsPerTrigger", 200)                # limite la taille d'un micro-batch
           .load())

    predictions = to_output(model.transform(parse(raw)))

    def write_batch(batch_df, batch_id):
        n = batch_df.count()
        if n == 0:
            return
        (batch_df.write.format("jdbc")
         .option("url", JDBC_URL).option("dbtable", args.table)
         .option("user", PG_USER).option("password", PG_PASSWORD)
         .option("driver", "org.postgresql.Driver")
         .mode("append").save())
        print(f"Micro-batch {batch_id} : {n} prédictions écrites dans {args.table}", flush=True)

    query = (predictions.writeStream
             .foreachBatch(write_batch)
             .option("checkpointLocation", args.checkpoint)
             .trigger(processingTime="5 seconds")
             .start())
    query.awaitTermination()
