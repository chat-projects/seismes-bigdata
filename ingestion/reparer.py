"""Répare les mois perdus dans HDFS (fichiers vides après un arrêt brutal de Docker).

Pour chaque fichier USGS de taille 0 dans HDFS :
  - supprime le fichier vide de HDFS ;
  - supprime le marqueur .done du mois dans le volume, pour qu'init.sh le retélécharge.

Usage : docker compose run --rm --no-deps hdfs-loader python /app/ingestion/reparer.py
Puis  : docker compose up -d   (init retélécharge ces mois, hdfs-loader les copie, Spark recalcule)
"""
import os

from hdfs import InsecureClient

SOURCE = os.environ.get("RAW_DIR", "/data/raw")
CIBLE = os.environ.get("HDFS_RAW", "/datalake/raw")
HDFS_WEB = os.environ.get("HDFS_WEB", "http://namenode:9870")


def main():
    client = InsecureClient(HDFS_WEB, user="root")
    mois_a_refaire = set()
    for dossier, _, fichiers in client.walk(CIBLE + "/usgs", status=True):
        for nom, info in fichiers:
            if info["length"] == 0 and nom.endswith(".geojson"):
                # usgs_2011-03_p1.geojson -> 2011-03
                mois_a_refaire.add(nom[len("usgs_"):len("usgs_") + 7])

    for mois in sorted(mois_a_refaire):
        annee = mois[:4]
        for nom in client.list(f"{CIBLE}/usgs/{annee}"):
            if nom.startswith(f"usgs_{mois}_"):
                client.delete(f"{CIBLE}/usgs/{annee}/{nom}")   # toutes les pages du mois
        marqueur = os.path.join(SOURCE, "usgs", annee, f"usgs_{mois}.done")
        if os.path.exists(marqueur):
            os.remove(marqueur)
        print("à retélécharger :", mois, flush=True)

    if os.path.exists(os.path.join(SOURCE, ".init_done")):
        os.remove(os.path.join(SOURCE, ".init_done"))
    print(f"{len(mois_a_refaire)} mois à retélécharger.")


if __name__ == "__main__":
    main()
