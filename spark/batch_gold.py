"""Job batch 2 : zone silver -> zone gold (agrégats lus par le tableau de bord).

Source : historique (silver/earthquakes) + séismes reçus en temps réel (silver/realtime).
Chaque agrégat est écrit en JSON (un petit fichier) dans /datalake/gold/<nom>.
"""
from pyspark.sql import functions as F

from common import DATALAKE, GOLD, SILVER, SILVER_RT, dedoublonner, session

MAG_GR_MIN, MAG_GR_MAX = 4.5, 7.5        # plage où le catalogue mondial est complet (ajustement G-R)


def charger(spark):
    df = spark.read.parquet(SILVER)
    try:
        rt = spark.read.parquet(SILVER_RT).select(*df.columns)
        df = dedoublonner(df.unionByName(rt))
    except Exception:                              # pas encore de données temps réel
        pass
    return df


def taille_hdfs(spark, chemin):
    """Taille d'un dossier du data lake, en octets (API Hadoop FileSystem)."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(chemin)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    return fs.getContentSummary(p).getLength() if fs.exists(p) else 0


def agregats(spark, df):
    seismes = df.filter(F.col("event_type") == "earthquake")
    m45 = (F.col("mag") >= 4.5).cast("int")
    g = {}

    g["resume"] = df.agg(
        F.count("*").alias("evenements"),
        F.sum((F.col("event_type") == "earthquake").cast("int")).alias("seismes"),
        F.sum(m45).alias("seismes_m45"),
        F.min("time").alias("debut"), F.max("time").alias("fin"),
        F.max("mag").alias("mag_max"),
        F.sum("energy_j").alias("energie_totale_j"),
        F.countDistinct("region").alias("regions"),
    ).withColumn("taille_brute_octets", F.lit(taille_hdfs(spark, DATALAKE + "/raw")))

    g["par_annee"] = (df.groupBy("year", "mag_class")
                      .agg(F.count("*").alias("n"), F.sum("energy_j").alias("energie_j")))

    g["par_mois"] = (df.groupBy(F.date_format("time", "yyyy-MM").alias("mois"))
                     .agg(F.count("*").alias("n"), F.sum(m45).alias("n_m45"), F.max("mag").alias("mag_max")))

    # Loi de Gutenberg-Richter : log10 N(>= M) = a - b M
    bins = (seismes.filter(F.col("mag").isNotNull())
            .groupBy(F.round(F.floor(F.col("mag") * 10) / 10, 1).alias("mag_bin")).count())
    from pyspark.sql.window import Window
    cumul = Window.orderBy(F.desc("mag_bin")).rowsBetween(Window.unboundedPreceding, Window.currentRow)
    gr = bins.withColumn("n_cumul", F.sum("count").over(cumul)).withColumnRenamed("count", "n")
    g["gutenberg_richter"] = gr
    pts = (gr.filter(F.col("mag_bin").between(MAG_GR_MIN, MAG_GR_MAX))
           .select(F.col("mag_bin").alias("x"), F.log10("n_cumul").alias("y")))
    g["gr_ajustement"] = (pts.agg(F.covar_pop("x", "y").alias("cov"), F.var_pop("x").alias("var"),
                                  F.avg("x").alias("mx"), F.avg("y").alias("my"), F.count("*").alias("points"))
                          .select((-F.col("cov") / F.col("var")).alias("b"),
                                  (F.col("my") - F.col("cov") / F.col("var") * F.col("mx")).alias("a"),
                                  F.lit(MAG_GR_MIN).alias("mag_min"), F.lit(MAG_GR_MAX).alias("mag_max"),
                                  "points"))

    g["profondeur"] = (seismes.filter(F.col("mag") >= 4.5)
                       .groupBy((F.floor(F.col("depth_km") / 10) * 10).cast("int").alias("profondeur_km"),
                                "mag_class").count())

    g["regions"] = (df.groupBy("region")
                    .agg(F.count("*").alias("n"), F.sum(m45).alias("n_m45"), F.max("mag").alias("mag_max"),
                         F.sum("energy_j").alias("energie_j"))
                    .orderBy(F.desc("n_m45")).limit(60))

    g["grille"] = (seismes.groupBy((F.floor(F.col("lat") / 2) * 2 + 1).alias("lat"),
                                   (F.floor(F.col("lon") / 2) * 2 + 1).alias("lon"))
                   .agg(F.count("*").alias("n"), F.sum(m45).alias("n_m45"), F.max("mag").alias("mag_max")))

    g["top_seismes"] = (seismes.filter(F.col("mag").isNotNull()).orderBy(F.desc("mag")).limit(100)
                        .select("time", "place", "region", "mag", "depth_km", "lon", "lat", "tsunami", "alert", "sig"))

    g["heure_locale"] = df.groupBy("event_type", "local_hour").count()

    g["types"] = df.groupBy("event_type").agg(F.count("*").alias("n"), F.avg("mag").alias("mag_moyenne"))

    g["tsunami"] = (seismes.filter(F.col("mag") >= 6.5)
                    .groupBy("year").agg(F.count("*").alias("seismes_m65"),
                                         F.sum("tsunami").alias("avec_alerte_tsunami")))
    return g


def main():
    spark = session("seismes-batch-gold")
    df = charger(spark).cache()
    for nom, table in agregats(spark, df).items():
        table.coalesce(1).write.mode("overwrite").json(f"{GOLD}/{nom}")
        print(f"gold/{nom:<20} {table.count():>6} ligne(s)", flush=True)
    spark.read.json(f"{GOLD}/resume").show(truncate=False, vertical=True)
    spark.stop()


if __name__ == "__main__":
    main()
