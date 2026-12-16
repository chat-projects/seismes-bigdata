#!/usr/bin/env bash
# Récupération des données brutes, exécutée par le conteneur "init" (voir docker-compose.yml).
# Tout est écrit dans le volume monté sur /data, tel que téléchargé (aucune transformation).
#
#   1. Catalogue mondial des séismes USGS (ComCat), GeoJSON, un fichier par mois et par page
#      de 20 000 événements (limite de l'API FDSN) : /data/raw/usgs/AAAA/usgs_AAAA-MM_pN.geojson
#   2. Limites et contours des plaques tectoniques (modèle PB2002, Bird 2003) : /data/raw/plates/
#
# Reprise automatique : un mois déjà terminé (fichier .done) n'est pas retéléchargé.
# Variables : START_YEAR (défaut 1985), END_DATE (défaut : 1er jour du mois en cours, exclu).
set -euo pipefail

DATA_DIR="${DATA_DIR:-/data/raw}"
START_YEAR="${START_YEAR:-1985}"
END_DATE="${END_DATE:-$(date -u +%Y-%m-01)}"
USGS_URL="${USGS_URL:-https://earthquake.usgs.gov/fdsnws/event/1/query}"
PLATES_URL="${PLATES_URL:-https://raw.githubusercontent.com/fraxen/tectonicplates/master/GeoJSON}"
PAGE=20000

command -v jq >/dev/null || apk add --no-cache jq >/dev/null    # lecture du JSON (nombre de séismes)

telecharger() {   # telecharger URL FICHIER : écrit d'abord dans .part, puis renomme (pas de fichier tronqué)
  curl -sS --fail --retry 8 --retry-delay 15 --retry-all-errors --max-time 600 -o "$2.part" "$1"
  mv "$2.part" "$2"
}

echo "== Plaques tectoniques"
mkdir -p "$DATA_DIR/plates"
for f in PB2002_boundaries.json PB2002_plates.json; do
  [[ -s "$DATA_DIR/plates/$f" ]] || telecharger "$PLATES_URL/$f" "$DATA_DIR/plates/$f"
done

echo "== Séismes USGS du ${START_YEAR}-01-01 au ${END_DATE} (exclu)"
debut="${START_YEAR}-01-01"
while [[ "$debut" < "$END_DATE" ]]; do
  fin=$(date -u -d "$debut +1 month" +%Y-%m-%d)
  mois=${debut:0:7}
  dossier="$DATA_DIR/usgs/${debut:0:4}"
  mkdir -p "$dossier"

  if [[ ! -f "$dossier/usgs_${mois}.done" ]]; then
    page=1; offset=1; total=0
    while true; do
      fichier="$dossier/usgs_${mois}_p${page}.geojson"
      telecharger "${USGS_URL}?format=geojson&starttime=${debut}&endtime=${fin}&orderby=time-asc&limit=${PAGE}&offset=${offset}" "$fichier"
      n=$(jq '.features | length' "$fichier")    # vide si l'API n'a rien renvoyé (HTTP 204)
      n=${n:-0}
      total=$((total + n))
      (( n < PAGE )) && break
      page=$((page + 1)); offset=$((offset + PAGE))
    done
    echo "$total" > "$dossier/usgs_${mois}.done"
    echo "$(date -u +%H:%M:%S) ${mois} : ${total} séismes, ${page} fichier(s)"
  fi
  debut="$fin"
done

echo "== Terminé"
du -sh "$DATA_DIR/usgs" "$DATA_DIR/plates"
touch "$DATA_DIR/.init_done"
