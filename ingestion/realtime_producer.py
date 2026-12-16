"""Producteur temps réel : flux GeoJSON public de l'USGS -> topic Kafka earthquakes_raw.

Le flux "all_day" (séismes des dernières 24 h, mis à jour chaque minute) est interrogé toutes
les 60 secondes. Chaque séisme est envoyé tel quel (une "feature" GeoJSON par message, clé = id).
Un séisme déjà envoyé n'est renvoyé que si l'USGS l'a mis à jour (champ properties.updated),
par exemple quand la magnitude est révisée.
"""
import json
import os
import time

import requests
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
FLUX = os.environ.get("USGS_FEED", "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson")
INTERVALLE = int(os.environ.get("INTERVALLE", "60"))
TOPICS = ["earthquakes_raw", "earthquakes_enriched", "earthquakes_alerts"]


def creer_topics():
    for essai in range(30):
        try:
            admin = KafkaAdminClient(bootstrap_servers=KAFKA)
            manquants = [NewTopic(t, num_partitions=3, replication_factor=1)
                         for t in TOPICS if t not in admin.list_topics()]
            if manquants:
                admin.create_topics(manquants)
            admin.close()
            return
        except Exception as e:                          # Kafka pas encore démarré
            print("Kafka pas prêt :", e, flush=True)
            time.sleep(5)
    raise SystemExit("Kafka injoignable")


def nouveautes(features, deja_vus):
    """Garde les séismes nouveaux ou mis à jour ; met à jour deja_vus {id: updated}."""
    for f in features:
        cle, maj = f["id"], f["properties"].get("updated")
        if deja_vus.get(cle) != maj:
            deja_vus[cle] = maj
            yield f


def main():
    creer_topics()
    producteur = KafkaProducer(bootstrap_servers=KAFKA, linger_ms=100,
                               key_serializer=str.encode,
                               value_serializer=lambda v: json.dumps(v).encode())
    deja_vus = {}
    print(f"Flux {FLUX} -> earthquakes_raw toutes les {INTERVALLE} s", flush=True)
    while True:
        try:
            r = requests.get(FLUX, timeout=60)
            r.raise_for_status()
            envoyes = 0
            for f in nouveautes(r.json()["features"], deja_vus):
                producteur.send("earthquakes_raw", key=f["id"], value=f)
                envoyes += 1
            producteur.flush()
            if len(deja_vus) > 50000:                    # le flux ne couvre que 24 h
                deja_vus = dict(list(deja_vus.items())[-20000:])
            print(f"{time.strftime('%H:%M:%S')} {envoyes} séisme(s) nouveau(x) ou mis à jour", flush=True)
        except Exception as e:
            print("Erreur :", e, flush=True)
        time.sleep(INTERVALLE)


if __name__ == "__main__":
    main()
