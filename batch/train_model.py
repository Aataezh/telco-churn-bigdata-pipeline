"""Voie froide : historique HDFS -> comparaison de 3 modèles -> tuning du meilleur -> modèle sauvegardé.

Tâche : classification binaire du churn (1 = le client part).
Lancement : voir README (spark-submit sur le cluster).
--quick : un seul modèle, pour avancer sur le streaming sans attendre.
"""
import argparse
import json
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier, GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

HDFS = "hdfs://namenode:8020"

parser = argparse.ArgumentParser()
parser.add_argument("--input", default=f"{HDFS}/telco/archive/events")
parser.add_argument("--model-out", default=None)
parser.add_argument("--quick", action="store_true",
                    help="mode rapide : un seul modèle (Random Forest), sans comparaison ni tuning")
parser.add_argument("--metrics-out", default=f"{HDFS}/telco/models/churn_v1_metrics")
parser.add_argument("--seed", type=int, default=42)
args = parser.parse_args()
if args.model_out is None:
    args.model_out = f"{HDFS}/telco/models/" + ("churn_dev" if args.quick else "churn_v1")

spark = SparkSession.builder.appName("train-churn-model").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------- 1. Données
# Variables disponibles AU MOMENT de la prédiction (pas d'identifiant, pas de Churn)
CATEGORICAL = ["gender", "Partner", "Dependents", "PhoneService", "MultipleLines",
               "InternetService", "OnlineSecurity", "OnlineBackup", "DeviceProtection",
               "TechSupport", "StreamingTV", "StreamingMovies", "Contract",
               "PaperlessBilling", "PaymentMethod"]
NUMERIC = ["SeniorCitizen", "tenure", "MonthlyCharges", "TotalCharges"]

history = spark.read.parquet(args.input)
# Le CSV peut avoir été rejoué plusieurs fois : un seul événement par client
df = (history.dropDuplicates(["customerID"])
      .withColumn("label", F.when(F.col("Churn") == "Yes", 1.0).otherwise(0.0))
      .withColumn("SeniorCitizen", F.col("SeniorCitizen").cast("double"))
      .withColumn("tenure", F.col("tenure").cast("double"))
      .select(*CATEGORICAL, *NUMERIC, "label")
      .cache())
total = df.count()
print(f"\nClients utilisés : {total}")
df.groupBy("label").count().show()

# ---------------------------------------------------------------- 2. Découpage
# Le découpage se fait AVANT toute transformation apprise : le test reste vierge.
train, test = df.randomSplit([0.8, 0.2], seed=args.seed)
train, test = train.cache(), test.cache()
n_train, n_test = train.count(), test.count()
print(f"Entraînement : {n_train} | Test : {n_test}")

# Poids de classe (le churn est minoritaire) calculés sur l'ENTRAÎNEMENT uniquement
pos = train.filter("label = 1.0").count()
neg = n_train - pos
w_pos = neg / pos
train = train.withColumn("weight", F.when(F.col("label") == 1.0, w_pos).otherwise(1.0))
print(f"Poids de la classe churn : {w_pos:.2f}")

# ---------------------------------------------------------------- 3. Préparation
# Tout est dans le Pipeline : il sera sauvegardé avec le modèle et réutilisé en streaming.
imputer = Imputer(strategy="median", inputCols=["TotalCharges"], outputCols=["TotalCharges_imp"])
indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in CATEGORICAL]
encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL],
                        outputCols=[f"{c}_ohe" for c in CATEGORICAL], handleInvalid="keep")
assembler = VectorAssembler(
    inputCols=[f"{c}_ohe" for c in CATEGORICAL] + ["SeniorCitizen", "tenure", "MonthlyCharges", "TotalCharges_imp"],
    outputCol="features", handleInvalid="keep")
prep = [imputer] + indexers + [encoder, assembler]

# ---------------------------------------------------------------- 4. Trois techniques
def make(name):
    if name == "LogisticRegression":
        return LogisticRegression(featuresCol="features", labelCol="label", weightCol="weight", maxIter=100)
    if name == "RandomForest":
        return RandomForestClassifier(featuresCol="features", labelCol="label", weightCol="weight",
                                      numTrees=50, maxDepth=5, seed=args.seed)
    return GBTClassifier(featuresCol="features", labelCol="label", weightCol="weight",
                         maxIter=30, maxDepth=4, seed=args.seed)

auc_pr = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderPR")
auc_roc = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC")

def metric(pred, name):
    return MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction",
                                             metricName=name, metricLabel=1.0).evaluate(pred)

def evaluate(pred):
    tp = pred.filter("label = 1 AND prediction = 1").count()
    tn = pred.filter("label = 0 AND prediction = 0").count()
    fp = pred.filter("label = 0 AND prediction = 1").count()
    fn = pred.filter("label = 1 AND prediction = 0").count()
    return {"tp": tp, "tn": tn, "fp": fp, "fn": fn,
            "accuracy": round((tp + tn) / (tp + tn + fp + fn), 4),
            "precision": round(metric(pred, "precisionByLabel"), 4),
            "recall": round(metric(pred, "recallByLabel"), 4),
            "f1": round(metric(pred, "fMeasureByLabel"), 4),
            "auc_roc": round(auc_roc.evaluate(pred), 4),
            "auc_pr": round(auc_pr.evaluate(pred), 4)}

# Référence simple : toujours prédire « le client reste »
base_acc = test.filter("label = 0").count() / n_test
print(f"\nRéférence (toujours 'reste') : accuracy = {base_acc:.4f}, recall churn = 0, F1 churn = 0")

if args.quick:
    # Mode développement : modèle utilisable tout de suite pour la couche streaming.
    # NE REMPLACE PAS la comparaison + tuning exigés par la fiche (lancement sans --quick).
    model = Pipeline(stages=prep + [make("RandomForest")]).fit(train)
    print("\n=== RandomForest (mode rapide) ===")
    print(json.dumps(evaluate(model.transform(test))))
    model.write().overwrite().save(args.model_out)
    print(f"\nModèle de développement sauvegardé : {args.model_out}")
    spark.stop()
    raise SystemExit(0)

results, fitted = {}, {}
for name in ["LogisticRegression", "RandomForest", "GBT"]:
    model = Pipeline(stages=prep + [make(name)]).fit(train)   # transformations apprises sur train seul
    results[name] = evaluate(model.transform(test))
    fitted[name] = model
    print(f"\n=== {name} ===")
    print(json.dumps(results[name]))

# ---------------------------------------------------------------- 5. Tuning du meilleur
best_name = max(results, key=lambda n: results[n]["auc_pr"])
print(f"\nTechnique retenue pour le tuning (meilleur AUC-PR) : {best_name}")
clf = make(best_name)
grid = ParamGridBuilder()
if best_name == "LogisticRegression":
    grid = grid.addGrid(clf.regParam, [0.0, 0.01, 0.1]).addGrid(clf.elasticNetParam, [0.0, 0.5])
elif best_name == "RandomForest":
    grid = grid.addGrid(clf.numTrees, [30, 80]).addGrid(clf.maxDepth, [4, 6])
else:
    grid = grid.addGrid(clf.maxIter, [20, 40]).addGrid(clf.maxDepth, [3, 5])
cv = CrossValidator(estimator=Pipeline(stages=prep + [clf]), estimatorParamMaps=grid.build(),
                    evaluator=auc_pr, numFolds=3, seed=args.seed)
cv_model = cv.fit(train)
tuned = cv_model.bestModel
results[f"{best_name}_tuned"] = evaluate(tuned.transform(test))
print(f"\n=== {best_name} après tuning ===")
print(json.dumps(results[f"{best_name}_tuned"]))
best_clf = tuned.stages[-1]
print("Meilleurs paramètres :", {p.name: v for p, v in best_clf.extractParamMap().items()
                                 if p.name in ("regParam", "elasticNetParam", "numTrees", "maxDepth", "maxIter")})

# ---------------------------------------------------------------- 6. Sauvegarde
tuned.write().overwrite().save(args.model_out)
print(f"\nModèle sauvegardé : {args.model_out}")

summary = spark.createDataFrame(
    [(k, *[float(v[m]) for m in ("accuracy", "precision", "recall", "f1", "auc_roc", "auc_pr")],
      int(v["tp"]), int(v["tn"]), int(v["fp"]), int(v["fn"])) for k, v in results.items()],
    ["modele", "accuracy", "precision", "recall", "f1", "auc_roc", "auc_pr", "tp", "tn", "fp", "fn"])
summary.coalesce(1).write.mode("overwrite").parquet(args.metrics_out)
print(f"Métriques sauvegardées : {args.metrics_out}")
summary.show(truncate=False)
spark.stop()
