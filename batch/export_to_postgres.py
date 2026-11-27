"""Restitution : copie les indicateurs batch et les métriques des modèles (HDFS) vers PostgreSQL.

Chaque table est entièrement remplacée à chaque exécution (le script peut être relancé sans doublon).
"""
import os
from pyspark.sql import SparkSession

HDFS = "hdfs://namenode:8020"
PG_USER = os.environ.get("POSTGRES_USER", "churn")
PG_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "change_me")
PG_DB = os.environ.get("POSTGRES_DB", "telco")
JDBC_URL = f"jdbc:postgresql://postgres:5432/{PG_DB}"

# chemin HDFS -> table PostgreSQL
SOURCES = {
    f"{HDFS}/telco/indicators/kpi_global": "ind_kpi_global",
    f"{HDFS}/telco/indicators/churn_par_contrat": "ind_churn_par_contrat",
    f"{HDFS}/telco/indicators/churn_par_internet": "ind_churn_par_internet",
    f"{HDFS}/telco/indicators/churn_par_paiement": "ind_churn_par_paiement",
    f"{HDFS}/telco/indicators/churn_par_anciennete": "ind_churn_par_anciennete",
    f"{HDFS}/telco/models/churn_v1_metrics": "model_metrics",
}

spark = SparkSession.builder.appName("export-to-postgres").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

for path, table in SOURCES.items():
    df = spark.read.parquet(path)
    (df.write.format("jdbc")
       .option("url", JDBC_URL).option("dbtable", table)
       .option("user", PG_USER).option("password", PG_PASSWORD)
       .option("driver", "org.postgresql.Driver")
       .mode("overwrite").save())
    print(f"{table} : {df.count()} ligne(s) écrite(s)", flush=True)

spark.stop()
