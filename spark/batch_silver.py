"""Job batch 1 : zone raw -> zone silver.

Lit les GeoJSON bruts de l'USGS dans HDFS (/datalake/raw/usgs), éclate chaque collection en une
ligne par séisme, normalise les colonnes (dates, magnitude, région, profondeur, énergie...),
supprime les doublons puis écrit du Parquet partitionné par année (/datalake/silver/earthquakes).
"""
from pyspark.sql import functions as F

from common import COLLECTION, RAW_USGS, SILVER, dedoublonner, normaliser, session


def construire_silver(spark, chemin_brut=RAW_USGS):
    brut = spark.read.schema(COLLECTION).option("multiLine", True).json(chemin_brut)
    features = brut.select(F.explode("features").alias("f"))
    return dedoublonner(normaliser(features))


def main():
    spark = session("seismes-batch-silver")
    silver = construire_silver(spark)
    (silver.repartition("year")
     .write.mode("overwrite").partitionBy("year").parquet(SILVER))

    relu = spark.read.parquet(SILVER)
    print("Séismes dans la zone silver :", relu.count())
    relu.groupBy("year").count().orderBy("year").show(100)
    spark.stop()


if __name__ == "__main__":
    main()
