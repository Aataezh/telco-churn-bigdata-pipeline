"""Voie froide : lecture de l'historique HDFS et calcul des indicateurs (Spark SQL)."""
from pyspark.sql import SparkSession

HDFS = "hdfs://namenode:8020"

spark = SparkSession.builder.appName("batch-indicators").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

history = spark.read.parquet(f"{HDFS}/telco/archive/events")

# Le producteur peut rejouer le CSV plusieurs fois : on garde un événement par client
df = history.dropDuplicates(["customerID"])
df.createOrReplaceTempView("customers")
print("Événements archivés :", history.count(), "| clients uniques :", df.count())

def churn_by(expr, alias):
    return f"""
        SELECT {expr} AS {alias}, COUNT(*) AS clients,
               ROUND(100 * AVG(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END), 2) AS taux_churn_pct
        FROM customers GROUP BY 1 ORDER BY taux_churn_pct DESC"""

queries = {
    "kpi_global": """
        SELECT COUNT(*) AS clients,
               ROUND(100 * AVG(CASE WHEN Churn = 'Yes' THEN 1 ELSE 0 END), 2) AS taux_churn_pct,
               ROUND(AVG(MonthlyCharges), 2) AS charge_mensuelle_moy,
               ROUND(AVG(tenure), 1) AS anciennete_moy_mois
        FROM customers""",
    "churn_par_contrat": churn_by("Contract", "contrat"),
    "churn_par_internet": churn_by("InternetService", "internet"),
    "churn_par_paiement": churn_by("PaymentMethod", "paiement"),
    "churn_par_anciennete": churn_by(
        "CASE WHEN tenure <= 12 THEN '0-12 mois' WHEN tenure <= 24 THEN '13-24 mois' "
        "WHEN tenure <= 48 THEN '25-48 mois' ELSE '49-72 mois' END", "tranche_anciennete"),
}

for name, sql in queries.items():
    res = spark.sql(sql)
    print(f"\n=== {name} ===")
    res.show(truncate=False)
    # Les indicateurs sont aussi sauvegardés dans HDFS (ils iront ensuite dans PostgreSQL)
    res.coalesce(1).write.mode("overwrite").parquet(f"{HDFS}/telco/indicators/{name}")