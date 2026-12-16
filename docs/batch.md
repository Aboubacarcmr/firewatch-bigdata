# Partie historique : HDFS et Spark batch

## Source retenue

La partie batch utilise les archives d'incendies actifs de NASA FIRMS au format CSV ou CSV compressé. Le choix recommandé est VIIRS NOAA-20, disponible depuis avril 2018, ou VIIRS S-NPP, disponible depuis janvier 2012. La demande d'archive est faite depuis la page NASA FIRMS Archive Download.

Pour respecter le sujet, le périmètre final doit produire plus de 2 Go de fichiers bruts. Les archives ne sont pas déposées dans Git : elles sont téléchargées localement dans `data/raw/nasa/` puis chargées dans HDFS.

## Préparer les liens NASA

1. Demander une archive FIRMS correspondant à la période et au périmètre décidés par le groupe.
2. Copier le modèle :

   ```bash
   cp data/config/nasa_archive_urls.example.txt data/config/nasa_archive_urls.txt
   ```

3. Remplacer les exemples par les liens reçus, un lien par ligne.
4. Télécharger les fichiers :

   ```bash
   docker compose --profile init run --rm -e DOWNLOAD_NASA=1 init-data
   ```

Les archives `.zip` sont décompressées automatiquement. Le script peut être relancé : les fichiers déjà présents ne sont pas téléchargés une deuxième fois.

Le script vérifie la taille totale des fichiers. Si elle est inférieure à 2 Go, il faut augmenter la période ou le périmètre de la demande NASA.

### Sans attendre une demande d'archive

La NASA propose aussi un fichier par pays et par année, en téléchargement direct. Pour atteindre 2 Go, on peut prendre plusieurs années pour des pays où il y a beaucoup de feux :

```bash
echo "https://firms.modaps.eosdis.nasa.gov/data/country/viirs-snpp/2023/viirs-snpp_2023_Luxembourg.csv" > data/config/nasa_archive_urls.txt
for annee in 2021 2022 2023 2024 2025; do
  for pays in Brazil Angola Australia Zambia Mozambique South_Sudan Central_African_Republic Democratic_Republic_of_the_Congo; do
    echo "https://firms.modaps.eosdis.nasa.gov/data/country/viirs-snpp/$annee/viirs-snpp_${annee}_$pays.csv"
  done
done >> data/config/nasa_archive_urls.txt
wc -l data/config/nasa_archive_urls.txt
```

Lancer ensuite le téléchargement de l'étape 4. Les fichiers de l'année en cours ne sont pas encore publiés sous cette forme : un lien vers 2026 arrêterait le téléchargement.

### Pourquoi ces années et ces pays

- **2021 à 2025** : cinq années complètes, pour pouvoir les comparer entre elles. Les feux de 2026 sont couverts par la partie temps réel.
- **Ces huit pays** : ils ont beaucoup de feux, sur trois continents (Afrique, Amérique du Sud, Océanie). Cela permet de dépasser les 2 Go demandés.

Avec cette liste, nous avons obtenu 3,1 Go de fichiers bruts et 42 700 026 détections valides. Le fichier du Luxembourg est un petit fichier d'essai. Les statistiques décrivent donc ces pays, pas le monde entier.

## Charger les fichiers dans HDFS

Une fois les archives disponibles dans `data/raw/nasa/`, lancer :

```bash
docker compose exec pyspark-notebook spark-submit /home/jovyan/work/jobs/load_historical_to_hdfs.py
```

Les lignes sources sont copiées dans HDFS sous :

```text
hdfs://namenode:9000/firewatch/raw/nasa
```

Le script remplace ce dossier à chaque chargement. Il ne faut donc le relancer qu'après avoir vérifié les fichiers locaux.

## Lancer le traitement Spark batch

```bash
docker compose exec pyspark-notebook /home/jovyan/work/scripts/run_batch.sh
```

Le job normalise les champs NASA FIRMS, retire les lignes sans latitude, longitude, date ou FRP, calcule un identifiant stable et supprime les doublons. Le format des événements est le même que dans la partie temps réel : il est décrit dans [realtime.md](realtime.md#format-des-événements). Les résultats sont enregistrés dans :

```text
hdfs://namenode:9000/firewatch/processed/batch/events
hdfs://namenode:9000/firewatch/processed/batch/daily
hdfs://namenode:9000/firewatch/processed/batch/monthly
hdfs://namenode:9000/firewatch/processed/batch/geographic_cells
```

## Vérifications pour la démonstration

```bash
docker compose exec namenode hdfs dfs -du -h /firewatch/raw/nasa
docker compose exec namenode hdfs dfs -ls /firewatch/processed/batch
```

À montrer pendant la soutenance : les fichiers dans HDFS, le lancement du job Spark, puis les dossiers Parquet créés avec les agrégations quotidiennes, mensuelles et géographiques.
