"""Job streaming : topic Kafka earthquakes_raw -> HDFS + topics enrichis.

Quatre sorties, à chaque micro-lot (toutes les 30 s) :
  1. HDFS raw/realtime      : les messages Kafka bruts, tels que reçus (JSON) ;
  2. HDFS silver/realtime   : les séismes normalisés (Parquet), relus par le job gold ;
  3. topic earthquakes_enriched : les séismes normalisés (lus par le tableau de bord) ;
  4. topic earthquakes_alerts   : magnitude >= 4,5 ou alerte tsunami.
"""
from pyspark.sql import functions as F

from common import CHECKPOINTS, FEATURE, KAFKA, RAW_RT, SILVER_RT, normaliser, session

SEUIL_ALERTE = 4.5


def decoder(kafka_df):
    return kafka_df.select(F.col("value").cast("string").alias("json"), F.col("timestamp").alias("recu"))


def enrichir(messages):
    return (normaliser(messages.select(F.from_json("json", FEATURE).alias("f")))
            .withColumn("is_alert", (F.col("mag") >= SEUIL_ALERTE) | (F.col("tsunami") == 1)))


def vers_kafka(df, topic):
    (df.select(F.col("id").alias("key"), F.to_json(F.struct(*[c for c in df.columns])).alias("value"))
     .write.format("kafka").option("kafka.bootstrap.servers", KAFKA).option("topic", topic).save())


def traiter_lot(lot, numero):
    lot = lot.persist()
    if lot.isEmpty():
        lot.unpersist()
        return
    (lot.withColumn("date", F.to_date("recu"))
     .select("date", "json").write.mode("append").partitionBy("date").text(RAW_RT))
    seismes = enrichir(lot).persist()
    seismes.drop("is_alert").write.mode("append").parquet(SILVER_RT)
    vers_kafka(seismes, "earthquakes_enriched")
    alertes = seismes.filter("is_alert")
    vers_kafka(alertes, "earthquakes_alerts")
    print(f"lot {numero} : {seismes.count()} séisme(s), {alertes.count()} alerte(s)", flush=True)
    seismes.unpersist()
    lot.unpersist()


def main():
    spark = session("seismes-streaming")
    source = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", KAFKA)
              .option("subscribe", "earthquakes_raw")
              .option("startingOffsets", "earliest")
              .option("failOnDataLoss", "false")
              .load())
    (decoder(source).writeStream
     .foreachBatch(traiter_lot)
     .option("checkpointLocation", CHECKPOINTS + "/stream_realtime")
     .trigger(processingTime="30 seconds")
     .start()
     .awaitTermination())


if __name__ == "__main__":
    main()
