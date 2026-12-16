"""Accès aux données pour le tableau de bord.

- agrégats historiques : zone gold de HDFS (JSON écrits par le job batch_gold), via WebHDFS ;
- plaques tectoniques : zone raw de HDFS ;
- séismes temps réel : derniers messages du topic Kafka earthquakes_enriched.

Variable LOCAL_DATALAKE : lire un dossier local au lieu de HDFS (développement hors cluster).
"""
import json
import os

import pandas as pd

HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
LOCAL = os.environ.get("LOCAL_DATALAKE")
RACINE = "/datalake"


class _Local:
    """Même interface que le client WebHDFS, sur un dossier local."""
    def _p(self, chemin):
        return LOCAL + chemin[len(RACINE):]

    def list(self, chemin):
        return sorted(os.listdir(self._p(chemin)))

    def read_text(self, chemin):
        with open(self._p(chemin), encoding="utf-8") as f:
            return f.read()


class _Hdfs:
    def __init__(self):
        from hdfs import InsecureClient
        self.c = InsecureClient(HDFS_WEB, user="root")

    def list(self, chemin):
        return self.c.list(chemin)

    def read_text(self, chemin):
        with self.c.read(chemin, encoding="utf-8") as f:
            return f.read()


def client():
    return _Local() if LOCAL else _Hdfs()


def lire_gold(nom):
    """Agrégat gold -> DataFrame (vide si le job batch n'a pas encore tourné)."""
    c, dossier = client(), f"{RACINE}/gold/{nom}"
    try:
        parts = [f for f in c.list(dossier) if f.startswith("part-") and f.endswith(".json")]
    except Exception:
        return pd.DataFrame()
    lignes = [json.loads(l) for p in parts for l in c.read_text(f"{dossier}/{p}").splitlines() if l.strip()]
    return pd.DataFrame(lignes)


def limites_plaques():
    """Limites des plaques (PB2002) -> (lons, lats) avec None entre deux segments, pour Plotly."""
    try:
        geo = json.loads(client().read_text(f"{RACINE}/raw/plates/PB2002_boundaries.json"))
    except Exception:
        return [], []
    lons, lats = [], []
    for f in geo["features"]:
        g = f["geometry"]
        lignes = [g["coordinates"]] if g["type"] == "LineString" else g["coordinates"]
        for ligne in lignes:
            for lon, lat, *_ in ligne:
                lons.append(lon)
                lats.append(lat)
            lons.append(None)
            lats.append(None)
    return lons, lats


def temps_reel(nb_messages=5000):
    """Derniers séismes normalisés publiés par le job streaming (une ligne par séisme)."""
    from kafka import KafkaConsumer, TopicPartition
    conso = KafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False, consumer_timeout_ms=3000,
                          value_deserializer=lambda b: json.loads(b.decode("utf-8")))
    try:
        parts = [TopicPartition("earthquakes_enriched", p)
                 for p in (conso.partitions_for_topic("earthquakes_enriched") or [])]
        if not parts:
            return pd.DataFrame()
        conso.assign(parts)
        fins = conso.end_offsets(parts)
        for tp in parts:
            conso.seek(tp, max(0, fins[tp] - nb_messages // len(parts)))
        messages = []
        while any(conso.position(tp) < fins[tp] for tp in parts):
            lot = conso.poll(timeout_ms=2000)
            if not lot:
                break
            messages += [m.value for ms in lot.values() for m in ms]
    finally:
        conso.close()
    return preparer_temps_reel(messages)


def preparer_temps_reel(messages):
    if not messages:
        return pd.DataFrame()
    df = pd.DataFrame(messages)
    df["time"] = pd.to_datetime(df["time"], utc=True, format="ISO8601")
    df["updated"] = pd.to_datetime(df["updated"], utc=True, format="ISO8601")
    return (df.sort_values("updated").drop_duplicates("id", keep="last")
              .sort_values("time", ascending=False).reset_index(drop=True))
