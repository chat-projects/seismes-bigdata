"""Copie des fichiers bruts du volume /data/raw vers HDFS (/datalake/raw), sans les transformer.

Lancé automatiquement par le service "hdfs-loader" une fois init.sh terminé.
Un fichier déjà présent dans HDFS avec la même taille n'est pas recopié : on peut relancer
le service après un téléchargement complémentaire.

Une fois copié dans HDFS (taille vérifiée), le fichier local du volume est supprimé, pour ne pas
stocker les données deux fois. Les marqueurs .done d'init.sh restent : un mois déjà copié n'est
pas retéléchargé. Mettre GARDER_LOCAL=1 pour conserver les copies locales.
"""
import os
import sys
import time

from hdfs import InsecureClient
from hdfs.util import HdfsError

SOURCE = os.environ.get("RAW_DIR", "/data/raw")
CIBLE = os.environ.get("HDFS_RAW", "/datalake/raw")
HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")
GARDER_LOCAL = os.environ.get("GARDER_LOCAL") == "1"


def attendre_hdfs(client, essais=60):
    """Le namenode reste quelques secondes en lecture seule (safe mode) au démarrage."""
    for _ in range(essais):
        try:
            client.makedirs(CIBLE)
            return
        except (HdfsError, OSError) as e:
            print("HDFS pas encore prêt :", str(e)[:80], flush=True)
            time.sleep(5)
    sys.exit("HDFS injoignable")


def fichiers_a_copier(client):
    for dossier, _, fichiers in os.walk(SOURCE):
        for nom in sorted(fichiers):
            if not (nom.endswith(".geojson") or nom.endswith(".json")):
                continue                                    # marqueurs .done, fichiers .part
            local = os.path.join(dossier, nom)
            distant = CIBLE + "/" + os.path.relpath(local, SOURCE).replace(os.sep, "/")
            info = client.status(distant, strict=False)
            if info is None or info["length"] != os.path.getsize(local):
                yield local, distant
            elif not GARDER_LOCAL and "/usgs/" in distant:
                os.remove(local)                            # déjà dans HDFS : copie locale inutile


def main():
    client = InsecureClient(HDFS_WEB, user="root")
    attendre_hdfs(client)
    n, octets = 0, 0
    for local, distant in fichiers_a_copier(client):
        client.makedirs(distant.rsplit("/", 1)[0])
        client.upload(distant, local, overwrite=True, replication=1)
        taille = os.path.getsize(local)
        if client.status(distant)["length"] != taille:
            sys.exit(f"Copie incomplète : {distant}")
        if not GARDER_LOCAL and "/usgs/" in distant:
            os.remove(local)                                # les données ne sont gardées que dans HDFS
        n += 1
        octets += taille
        print(f"{n:>5} {octets / 1e9:6.2f} Go  {distant}", flush=True)
    total = client.content(CIBLE)
    print(f"Copiés : {n} fichier(s). HDFS {CIBLE} : {total['fileCount']} fichiers, "
          f"{total['length'] / 1e9:.2f} Go")


if __name__ == "__main__":
    main()
