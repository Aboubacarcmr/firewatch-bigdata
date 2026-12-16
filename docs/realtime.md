# Chaîne temps réel

```mermaid
flowchart LR
    A["Fichiers publics FIRMS, API ou démo"] --> B["firms_producer.py"]
    B --> C["Kafka : fire-events"]
    C --> D["stream_fire_events.py"]
    D --> E["HDFS : events et agg_10min"]
    E --> F["Dashboard Streamlit"]
```

## Prérequis

1. Docker et Docker Compose.
2. Seulement pour le mode `api`, une clé FIRMS gratuite à demander sur <https://firms.modaps.eosdis.nasa.gov/api/map_key/>. Les modes `public` et `demo` n'en ont pas besoin.
3. Copier le modèle de configuration, puis renseigner `FIRMS_MAP_KEY` dans `.env` si on a une clé :

   ```bash
   cp -n .env.example .env
   ```

Le fichier `.env` est ignoré par Git. La clé ne doit jamais être commitée.

## Lancement

Toutes les commandes se lancent depuis la racine du projet.

### 1. Démarrer les services et créer le topic

```bash
mkdir -p work/checkpoints && chmod a+rwx work/checkpoints
docker compose up -d --build
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic fire-events --partitions 3 --replication-factor 1
```

Le `chmod` permet à l'utilisateur du conteneur d'écrire les checkpoints dans le dossier partagé. Après une modification de `.env`, relancer `docker compose up -d`.

### 2. Alimenter Kafka

Avec les vraies détections des dernières 24 heures, sans clé :

```bash
docker compose exec pyspark-notebook python work/scripts/firms_producer.py --mode public
```

Avec les données de démonstration :

```bash
docker compose exec pyspark-notebook python work/scripts/firms_producer.py --mode demo --once
```

Avec l'API FIRMS, interrogée toutes les 10 minutes :

```bash
docker compose exec pyspark-notebook python work/scripts/firms_producer.py --mode api
```

| Option | Rôle | Valeur par défaut |
|---|---|---|
| `--interval` | secondes entre deux lectures | `600` |
| `--zone` | `world` ou `ouest,sud,est,nord` | `world` |
| `--sources` | capteurs FIRMS, séparés par des virgules | les trois capteurs VIIRS |
| `--days` | nombre de jours relus (1 à 5), mode `api` seulement | `1` |
| `--once` | un seul envoi, puis arrêt | désactivé |

Pour une zone qui commence par un nombre négatif, écrire `--zone=-10,35,30,60`.

Pour voir les messages dans Kafka :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic fire-events --from-beginning --max-messages 3
```

### 3. Lancer le streaming

```bash
docker compose exec pyspark-notebook spark-submit \
  --master spark://spark-master:7077 work/jobs/stream_fire_events.py
```

Le premier lancement télécharge le connecteur Kafka : il faut Internet. `Ctrl+C` arrête le job. Avec `--once` en fin de commande, il traite les messages déjà présents puis s'arrête.

Pour vérifier les résultats :

```bash
docker compose exec namenode hdfs dfs -ls -R /firewatch/processed/stream
```

### 4. Ouvrir le dashboard

```bash
docker compose exec pyspark-notebook streamlit run work/dashboard/app.py --server.port 8501
```

Ouvrir ensuite <http://localhost:8501>. La page se met à jour toutes les 30 secondes. Le fond de carte est chargé depuis Internet par le navigateur.

## Format des événements

Chaque message Kafka est un JSON qui suit le schéma commun :

| Champ | Contenu |
|---|---|
| `event_id` | identifiant stable de la détection |
| `source` | jeu FIRMS, par exemple `VIIRS_NOAA20_NRT`, ou `DEMO` |
| `satellite` | `Suomi-NPP`, `NOAA-20`, `NOAA-21`, `Aqua` ou `Terra` |
| `latitude`, `longitude` | position en degrés |
| `acq_date`, `acq_time` | passage du satellite en UTC, formats `AAAA-MM-JJ` et `HHMM` |
| `brightness` | température de brillance en kelvins |
| `confidence` | `low`, `nominal` ou `high` |
| `frp` | puissance du feu en mégawatts |
| `ingestion_ts` | heure de lecture par le producteur, en UTC |

`event_id` est le SHA-256 du texte `satellite|latitude|longitude|acq_date|acq_time`, avec 5 décimales pour les coordonnées. Le traitement batch utilise la même règle, donc les deux parties sont comparables.

MODIS donne la confiance en pourcentage. Elle est convertie ainsi : moins de 30 pour `low`, de 30 à 79 pour `nominal`, 80 et plus pour `high`.

## Traitement

- **Validation :** un message est écarté si le JSON est illisible, si l'identifiant, la date ou la FRP manque, si la FRP est négative ou si les coordonnées sont impossibles.
- **Doublons :** le producteur relit toute la journée à chaque appel. Il n'envoie que les nouveautés, et Spark élimine les doublons restants par `event_id`, par exemple après un redémarrage.
- **Retard :** les fenêtres utilisent l'heure du passage du satellite, pas celle de réception. Le watermark de 2 jours accepte les données publiées en retard. Avec `--days` supérieur à 2, les détections plus anciennes peuvent être ignorées.

| Dossier HDFS | Contenu |
|---|---|
| `/firewatch/processed/stream/events/` | événements nettoyés, partitionnés par `acq_date` |
| `/firewatch/processed/stream/agg_10min/` | nombre de détections et FRP moyenne par fenêtre de 10 minutes |

Une fenêtre peut apparaître plusieurs fois dans `agg_10min`, car elle est réécrite quand de nouvelles détections arrivent. Il faut garder la ligne qui a le plus grand `updated_at`, comme le fait le dashboard.

## Mode démo

Le fichier `work/demo/fires_demo.csv` contient 140 détections **fictives**. Elles sont redatées à l'envoi pour paraître récentes et portent la source `DEMO`. Le dashboard affiche alors un avertissement.

Le mode démo envoie aussi 5 doublons et 3 messages invalides. Après un premier envoi, le dashboard doit afficher exactement 140 détections.

## Tests

Les tests du producteur n'ont besoin ni de Kafka ni d'Internet :

```bash
docker compose exec pyspark-notebook python -m unittest discover work/tests
```

## Repartir de zéro

À faire par exemple pour retirer les données de démonstration. Arrêter le streaming et le producteur, puis supprimer les résultats, les checkpoints **et** le topic. En garder un seul donnerait des résultats incohérents.

```bash
docker compose exec namenode hdfs dfs -rm -r /firewatch/processed/stream
docker compose exec pyspark-notebook rm -rf work/checkpoints/stream
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic fire-events
```

Recréer ensuite le topic avec la commande de l'étape 1.

## Problèmes fréquents

| Symptôme | Solution |
|---|---|
| `FIRMS_MAP_KEY est vide` | compléter `.env`, relancer `docker compose up -d`, ou utiliser `--mode public` |
| Erreur HTTP 400 de l'API | vérifier la clé, la zone et le nom des sources |
| `UnknownTopicOrPartitionException` | créer le topic (étape 1) avant le streaming |
| `Permission denied` sur les checkpoints | refaire le `chmod` de l'étape 1 |
| Le job attend des ressources | un autre job occupe les 2 cœurs du worker : l'arrêter d'abord |
