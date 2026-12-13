"""Vérifie que Spark s'exécute sur YARN et lit les commandes de la livraison J1 dans HDFS."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check-yarn").getOrCreate()
sc = spark.sparkContext

print("MASTER         :", sc.master)          # attendu : yarn
print("APPLICATION ID :", sc.applicationId)   # attendu : application_...

# hdfs:///... utilise le système de fichiers par défaut (fs.defaultFS).
# Chaque part CSV a son propre en-tête : Spark le saute fichier par fichier avec header=true.
df = spark.read.option("header", True).csv("hdfs:///data/landing/commandes/J1")
print("LIGNES COMMANDES :", df.count())       # attendu : 101200 pour l'échantillon J1
df.printSchema()

spark.stop()
