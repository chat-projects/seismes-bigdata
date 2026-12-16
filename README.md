# Séismes dans le monde : architecture Big Data distribuée

Ingestion, persistance, traitement et visualisation du catalogue mondial des séismes de l'USGS
(United States Geological Survey) : **historique depuis 1985** (3,2 Go de GeoJSON brut)
et **flux temps réel** (mis à jour chaque minute).

Membres : voir [members.md](members.md).

## Lancer le projet

Prérequis : Docker Desktop (8 Go de mémoire conseillés), connexion Internet,
**au moins 15 Go libres sur le disque** (images Docker + données HDFS + Parquet).

```bash
docker compose up -d --build
```

Tout s'enchaîne automatiquement :

| Étape | Service | Durée indicative |
|---|---|---|
| Téléchargement des données brutes (1985 → mois en cours) | `init` (exécute `init/init.sh`) | 30 à 60 min selon la connexion |
| Copie des fichiers bruts dans HDFS | `hdfs-loader` | quelques minutes |
| Normalisation puis agrégats Spark | `spark-batch` | 10 à 20 min |
| Temps réel : USGS → Kafka → Spark → HDFS | `producer`, `spark-stream` | dès le démarrage |

Le **tableau de bord** est sur http://localhost:8501. L'onglet *Temps réel* fonctionne au bout de
quelques minutes ; les onglets historiques se remplissent à la fin de `spark-batch`.

Suivre l'avancement :

```bash
docker compose logs -f init          # téléchargement, mois par mois
docker compose logs -f spark-batch   # jobs Spark batch
docker compose logs -f spark-stream  # micro-lots temps réel
```

Période : par défaut depuis 1985 (variable `START_YEAR`). Réduire la période (démonstration rapide, mais moins de 2 Go) :
`START_YEAR=2023 docker compose up -d --build` (PowerShell : `$env:START_YEAR=2023; docker compose up -d --build`).

Recalculer les agrégats pour y inclure les séismes reçus en temps réel :

```bash
docker compose run --rm --no-deps spark-batch /usr/local/spark/bin/spark-submit --py-files common.py batch_gold.py
```

| Interface | Adresse |
|---|---|
| Tableau de bord (Streamlit) | http://localhost:8501 |
| HDFS (explorer : *Utilities → Browse the file system*) | http://localhost:9870 |
| Master Spark | http://localhost:8080 |
| Application Spark streaming / batch | http://localhost:4040 / http://localhost:4041 |

## Résultats obtenus (exécution complète du 16/12/2026)

| Indicateur | Valeur |
|---|---|
| Données brutes dans HDFS | 3,22 Go (GeoJSON USGS + plaques PB2002) |
| Période | janvier 1985 → décembre 2026 |
| Événements (après dédoublonnage) | 4 493 880 |
| Séismes de magnitude ≥ 4,5 | 253 325 |
| Magnitude maximale | 9,1 (Tōhoku 2011, Sumatra 2004) |
| Pente b de Gutenberg-Richter (M 4,5 à 7,5) | 1,04 |

## En cas de problème

| Symptôme | Solution |
|---|---|
| Docker s'arrête pendant le téléchargement | disque plein : libérer de la place, puis `docker compose up -d` (les mois terminés ne sont pas retéléchargés) |
| `hdfs-loader` affiche « Name node is in safe mode » longtemps | `docker exec namenode hdfs dfs -safemode leave` |
| Années presque vides dans l'onglet Historique | fichiers vides après un arrêt brutal : `docker compose run --rm --no-deps hdfs-loader python /app/ingestion/reparer.py` puis `docker compose up -d` |
| `spark-stream` échoue sur un bloc manquant | `docker compose stop spark-stream`, supprimer `/datalake/_checkpoints/stream_realtime`, `/datalake/silver/realtime` et `/datalake/raw/realtime` avec `hdfs dfs -rm -r`, puis `docker compose up -d spark-stream` (Kafka rejoue les messages) |
| Chrome traduit la page du tableau de bord | désactiver la traduction pour `localhost` |

## Architecture

```
            ┌──────────── historique ────────────┐        ┌────────── temps réel ──────────┐
 USGS FDSN API (GeoJSON, mois par mois)            USGS flux all_day.geojson (chaque minute)
            │ init.sh (volume Docker)                             │ producer (Python)
            ▼                                                     ▼
   HDFS /datalake/raw/usgs, raw/plates                 Kafka  earthquakes_raw
            │ hdfs-loader                                         │ Spark Structured Streaming
            ▼                                                     ├──► HDFS raw/realtime (JSON brut)
   Spark batch_silver ──► HDFS silver/earthquakes      ├──► HDFS silver/realtime (Parquet)
            (Parquet, partitionné par année)                      ├──► Kafka earthquakes_enriched
            │                                                     └──► Kafka earthquakes_alerts (M ≥ 4,5, tsunami)
            ▼
   Spark batch_gold (historique + temps réel) ──► HDFS gold/* (agrégats JSON)
            │                                                     │
            └─────────────────────► Streamlit ◄───────────────────┘
```

### Organisation du data lake (HDFS)

| Zone | Chemin | Contenu |
|---|---|---|
| raw | `/datalake/raw/usgs/AAAA/usgs_AAAA-MM_pN.geojson` | réponses de l'API USGS, telles que téléchargées |
| raw | `/datalake/raw/plates/PB2002_*.json` | limites et contours des plaques tectoniques (jeu complémentaire) |
| raw | `/datalake/raw/realtime/date=AAAA-MM-JJ/` | messages Kafka bruts du temps réel |
| silver | `/datalake/silver/earthquakes/year=AAAA/` | une ligne par séisme, normalisée (Parquet) |
| silver | `/datalake/silver/realtime/` | séismes temps réel normalisés (Parquet) |
| gold | `/datalake/gold/<agrégat>/` | agrégats prêts pour le tableau de bord (JSON) |

### Normalisation (zone silver)

Dates en UTC, région extraite du lieu (`"12 km SW of Ilave, Peru"` → `Peru`), type d'événement
(séisme, tir de carrière, explosion…), classes de magnitude et de profondeur, énergie libérée
(log10 E = 1,5 M + 4,8), heure solaire locale (heure UTC + longitude / 15), dédoublonnage
(version la plus récente d'un séisme révisé).

## Choix de la stack

| Besoin | Choix | Pourquoi |
|---|---|---|
| Stockage distribué | **HDFS** (Hadoop 3.2, namenode + datanode) | exigé ; stockage des fichiers bruts et des zones raw / silver / gold |
| Temps réel | **Kafka** 3.9 (mode KRaft, sans Zookeeper) | exigé ; découple le producteur et Spark, permet de rejouer les messages |
| Traitement | **Spark** 3.5 (standalone) : batch + Structured Streaming | exigé ; même code de normalisation (`common.py`) pour l'historique et le temps réel |
| Format silver | **Parquet** partitionné par année | colonnes typées et compressées, lecture sélective par année |
| Récupération | **init.sh** (curl) dans un conteneur Alpine | demandé ; reprise automatique (un mois terminé n'est pas retéléchargé) |
| Restitution | **Streamlit + Plotly** | tableau de bord interactif en Python, rafraîchissement automatique du temps réel |
| Jeu de données | **USGS ComCat** + plaques **PB2002** | API publique sans clé, historique volumineux, flux temps réel natif |

## Questions explorées dans le tableau de bord

- Où ont lieu les séismes ? Ils dessinent les limites des plaques tectoniques (carte de densité).
- La loi de **Gutenberg-Richter** : chaque magnitude supplémentaire divise le nombre de séismes par
  environ 10 (pente b calculée par Spark).
- Évolution par année et par mois, par classe de magnitude ; profondeur des séismes forts.
- Régions les plus actives ; plus forts séismes de la période ; séismes forts et alertes tsunami.
- **L'activité humaine visible dans les données** : les tirs de carrière et explosions se concentrent
  aux heures de travail (heure locale), contrairement aux séismes naturels.
- Temps réel : séismes des dernières 24 h, alertes (M ≥ 4,5 ou tsunami).

## Contenu du dépôt

```
docker-compose.yml          tous les services
hadoop.env                  configuration HDFS (réplication 1 : un seul datanode)
docker/Dockerfile           image Python/Spark commune (connecteur Kafka inclus)
init/init.sh                téléchargement des données brutes dans un volume
ingestion/load_hdfs.py      volume -> HDFS (raw)
ingestion/realtime_producer.py   flux USGS -> Kafka
ingestion/reparer.py        retélécharge les mois vides après un arrêt brutal
spark/common.py             session, schéma USGS, normalisation (partagé batch / streaming)
spark/batch_silver.py       raw -> silver
spark/batch_gold.py         silver -> gold
spark/stream_realtime.py    Kafka -> HDFS + topics enrichis
dashboard/                  tableau de bord Streamlit
members.md                  membres du groupe
```
