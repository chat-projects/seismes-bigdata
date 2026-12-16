"""Code partagé par les jobs Spark : session, chemins du data lake, schéma USGS, normalisation."""
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

DATALAKE = os.environ.get("DATALAKE", "hdfs://namenode:9000/datalake")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
CHECKPOINTS = os.environ.get("CHECKPOINTS", DATALAKE + "/_checkpoints")

RAW_USGS = DATALAKE + "/raw/usgs/*/*.geojson"
SILVER = DATALAKE + "/silver/earthquakes"              # historique normalisé (Parquet, partitionné par année)
SILVER_RT = DATALAKE + "/silver/realtime"              # temps réel normalisé (Parquet)
RAW_RT = DATALAKE + "/raw/realtime"                    # messages Kafka bruts (JSON)
GOLD = DATALAKE + "/gold"                              # agrégats pour le tableau de bord (JSON)


def session(nom, coeurs=1):
    spark = (SparkSession.builder.appName(nom)
             .master(os.environ.get("SPARK_MASTER", "spark://spark-master:7077"))
             .config("spark.cores.max", str(coeurs))
             .config("spark.executor.memory", os.environ.get("EXECUTOR_MEMORY", "1g"))
             .config("spark.sql.shuffle.partitions", "16")
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


# --- Schéma d'une "feature" GeoJSON USGS -------------------------------------------------
# Schéma explicite : Spark n'a pas à relire les Go de données pour le deviner.
PROPRIETES = T.StructType([
    T.StructField("mag", T.DoubleType()),
    T.StructField("place", T.StringType()),
    T.StructField("time", T.LongType()),               # millisecondes depuis 1970 (UTC)
    T.StructField("updated", T.LongType()),
    T.StructField("felt", T.IntegerType()),
    T.StructField("cdi", T.DoubleType()),
    T.StructField("mmi", T.DoubleType()),
    T.StructField("alert", T.StringType()),            # alerte PAGER : green / yellow / orange / red
    T.StructField("status", T.StringType()),
    T.StructField("tsunami", T.IntegerType()),
    T.StructField("sig", T.IntegerType()),
    T.StructField("net", T.StringType()),
    T.StructField("code", T.StringType()),
    T.StructField("nst", T.IntegerType()),
    T.StructField("dmin", T.DoubleType()),
    T.StructField("rms", T.DoubleType()),
    T.StructField("gap", T.DoubleType()),
    T.StructField("magType", T.StringType()),
    T.StructField("type", T.StringType()),
    T.StructField("title", T.StringType()),
])

FEATURE = T.StructType([
    T.StructField("id", T.StringType()),
    T.StructField("properties", PROPRIETES),
    T.StructField("geometry", T.StructType([T.StructField("coordinates", T.ArrayType(T.DoubleType()))])),
])

COLLECTION = T.StructType([T.StructField("features", T.ArrayType(FEATURE))])


# --- Normalisation ------------------------------------------------------------------------
CLASSES_MAG = [(2.5, "1. < 2,5 (micro)"), (4.5, "2. 2,5 - 4,5 (faible)"), (6.0, "3. 4,5 - 6 (modéré)"),
               (7.0, "4. 6 - 7 (fort)"), (99, "5. >= 7 (majeur)")]


def classe_magnitude(mag):
    expr = F.when(mag.isNull(), "0. inconnue")
    for seuil, nom in CLASSES_MAG:
        expr = expr.when(mag < seuil, nom)
    return expr


def normaliser(features):
    """DataFrame avec une colonne "f" (struct FEATURE) -> une ligne propre par séisme."""
    p, coords = F.col("f.properties"), F.col("f.geometry.coordinates")
    lieu = p["place"]
    return (features
            .filter(F.col("f.id").isNotNull() & (F.size(coords) >= 2))
            .select(
                F.col("f.id").alias("id"),
                F.timestamp_millis(p["time"]).alias("time"),
                F.timestamp_millis(p["updated"]).alias("updated"),
                # USGS code une magnitude inconnue par -9.99 : on la remplace par null
                F.when(p["mag"] > -5, p["mag"]).alias("mag"),
                F.lower(p["magType"]).alias("mag_type"),
                lieu.alias("place"),
                # "12 km SW of Ilave, Peru" -> "Peru" ; "Fiji region" (sans virgule) -> inchangé
                F.trim(F.when(lieu.contains(","), F.element_at(F.split(lieu, ","), -1)).otherwise(lieu))
                 .alias("region"),
                coords[0].alias("lon"),
                coords[1].alias("lat"),
                coords[2].alias("depth_km"),
                F.coalesce(p["type"], F.lit("earthquake")).alias("event_type"),
                F.coalesce(p["tsunami"], F.lit(0)).alias("tsunami"),
                p["sig"].alias("sig"),
                p["felt"].alias("felt"),
                p["alert"].alias("alert"),
                p["status"].alias("status"),
                p["net"].alias("net"))
            .withColumn("year", F.year("time"))
            .withColumn("month", F.month("time"))
            .withColumn("mag_class", classe_magnitude(F.col("mag")))
            .withColumn("depth_class", F.when(F.col("depth_km") < 70, "superficiel (< 70 km)")
                                        .when(F.col("depth_km") < 300, "intermédiaire (70-300 km)")
                                        .otherwise("profond (>= 300 km)"))
            # Énergie libérée (relation de Gutenberg-Richter) : log10(E en joules) = 1,5 M + 4,8
            .withColumn("energy_j", F.pow(F.lit(10.0), 1.5 * F.col("mag") + 4.8))
            # Heure solaire locale approximative : heure UTC + longitude / 15
            .withColumn("local_hour", F.pmod(F.floor(F.hour("time") + F.minute("time") / 60.0
                                                     + F.col("lon") / 15), F.lit(24)).cast("int")))


def dedoublonner(df):
    """Un même séisme peut apparaître deux fois (bornes des fenêtres de téléchargement,
    mises à jour en temps réel) : on garde sa version la plus récente."""
    from pyspark.sql.window import Window
    w = Window.partitionBy("id").orderBy(F.desc_nulls_last("updated"))
    return df.withColumn("_r", F.row_number().over(w)).filter("_r = 1").drop("_r")
