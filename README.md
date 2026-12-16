# FireWatch

FireWatch est notre projet Big Data de groupe. Il suit les incendies de forêt dans le monde à partir des détections faites par les satellites de la NASA (données FIRMS/VIIRS).

Nous voulions répondre à deux questions :

- **Que s'est-il passé ?** On analyse les archives d'incendies avec un traitement batch.
- **Que se passe-t-il en ce moment ?** On suit les nouvelles détections en temps réel et on les affiche dans un dashboard.

## Architecture

```mermaid
flowchart LR
    A["Archives NASA (CSV)"] --> B["HDFS : données brutes"]
    B --> C["Spark batch"]
    C --> D["HDFS : résultats Parquet"]
    E["Détections FIRMS récentes"] --> F["Producteur Python"]
    F --> G["Kafka : fire-events"]
    G --> H["Spark Streaming"]
    H --> D
    D --> I["Dashboard Streamlit"]
```

| Outil | Pourquoi nous l'utilisons |
|---|---|
| HDFS | stocker les gros fichiers bruts et les résultats |
| Kafka | recevoir les détections une par une, sans en perdre si Spark est arrêté |
| Spark | nettoyer et agréger les données, en batch et en streaming |
| Parquet | format compact et rapide à relire |
| Streamlit | faire un dashboard simple en Python |
| Docker Compose | lancer tout le projet avec la même configuration chez chacun |

## Organisation du projet

```text
docker-compose.yml               services HDFS, Kafka, Spark et Jupyter
docker/Dockerfile                image Spark avec nos bibliothèques Python
init.sh                          téléchargement des archives NASA
data/                            données locales, jamais envoyées sur GitHub
docs/                            explications détaillées de chaque partie
work/jobs/                       traitements Spark
work/scripts/                    producteur Kafka et lancement du batch
work/dashboard/                  dashboard Streamlit
work/demo/                       petit jeu de données fictif
work/tests/                      tests du producteur
```

## Lancer le projet

Il faut Docker, Docker Compose et environ 8 Go de mémoire disponible. Toutes les commandes se lancent depuis la racine du projet.

### 1. Démarrer les services

```bash
cp -n .env.example .env
mkdir -p work/checkpoints && chmod a+rwx work/checkpoints
docker compose up -d --build
docker compose ps
```

On doit voir 6 conteneurs. Les conteneurs Spark peuvent être indiqués `unhealthy` : l'image vérifie si Jupyter répond, alors qu'ils ne le lancent pas. Ce n'est pas une erreur.

| Interface | Adresse |
|---|---|
| Dashboard (après l'étape 2) | <http://localhost:8501> |
| HDFS | <http://localhost:9870> |
| Spark | <http://localhost:8080> |
| JupyterLab | <http://localhost:8888> |

### 2. Partie temps réel

Créer le topic Kafka et envoyer les vraies détections des dernières 24 heures :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic fire-events --partitions 3 --replication-factor 1

docker compose exec pyspark-notebook python work/scripts/firms_producer.py --mode public --once
```

Lancer le streaming et laisser ce terminal ouvert :

```bash
docker compose exec pyspark-notebook spark-submit \
  --master spark://spark-master:7077 work/jobs/stream_fire_events.py
```

Dans un deuxième terminal, lancer le dashboard :

```bash
docker compose exec pyspark-notebook streamlit run work/dashboard/app.py --server.port 8501
```

Le fichier de la NASA peut contenir environ 200 000 détections, soit un jour et demi de données dans le monde : le streaming met quelques minutes à tout traiter la première fois.

Le producteur a trois modes :

| Mode | Données | Clé NASA |
|---|---|---|
| `--mode public` | vraies détections des dernières 24 heures | non |
| `--mode api` | vraies détections, avec choix du nombre de jours | oui, [gratuite](https://firms.modaps.eosdis.nasa.gov/api/map_key/), à mettre dans `.env` |
| `--mode demo` | 140 détections fictives, pour tester sans Internet | non |

Sans l'option `--once`, le producteur continue et cherche les nouveautés toutes les 10 minutes.

Le dashboard a trois onglets :

- **Temps réel** : les détections récentes traitées par Spark Streaming ;
- **Historique** : les statistiques par mois, par jour et par zone calculées par le batch ;
- **HDFS** : la taille et le nombre de fichiers de chaque dossier.

### 3. Partie batch

Arrêter d'abord le streaming avec `Ctrl+C` : notre worker n'a que 2 cœurs, et le batch attendrait son tour.

Pour un essai rapide, on peut utiliser un petit fichier réel de la NASA, les détections de 2023 au Luxembourg :

```bash
echo "https://firms.modaps.eosdis.nasa.gov/data/country/viirs-snpp/2023/viirs-snpp_2023_Luxembourg.csv" \
  > data/config/nasa_archive_urls.txt
```

Pour le traitement complet, mettre dans ce fichier les liens des archives NASA, un par ligne. La demande d'archives est expliquée dans [docs/batch.md](docs/batch.md).

Ensuite, télécharger les fichiers, les charger dans HDFS et lancer le traitement :

```bash
docker compose --profile init run --rm -e DOWNLOAD_NASA=1 init-data
docker compose exec pyspark-notebook spark-submit work/jobs/load_historical_to_hdfs.py
docker compose exec pyspark-notebook work/scripts/run_batch.sh
```

Recharger ensuite la page du dashboard : les résultats sont dans l'onglet **Historique**.

### 4. Vérifier les résultats

```bash
docker compose exec namenode hdfs dfs -du -h /firewatch/raw/nasa
docker compose exec namenode hdfs dfs -ls /firewatch/processed/batch /firewatch/processed/stream
docker compose exec pyspark-notebook python -m unittest discover work/tests
```

### 5. Arrêter

```bash
docker compose stop
```

Les données sont conservées. `docker compose down -v` les supprime.

## Ce que produit le projet

| Dossier HDFS | Contenu |
|---|---|
| `/firewatch/raw/nasa` | archives brutes de la NASA |
| `/firewatch/processed/batch/events` | détections historiques nettoyées |
| `/firewatch/processed/batch/daily` | nombre de feux et puissance par jour |
| `/firewatch/processed/batch/monthly` | nombre de feux et puissance par mois |
| `/firewatch/processed/batch/geographic_cells` | nombre de feux et puissance par case de 1° sur 1° |
| `/firewatch/processed/stream/events` | détections récentes nettoyées |
| `/firewatch/processed/stream/agg_10min` | nombre de feux et puissance moyenne par fenêtre de 10 minutes |

La puissance d'un feu s'appelle la FRP (*Fire Radiative Power*) et se mesure en mégawatts.

## Les difficultés que nous avons rencontrées

- **Les doublons.** L'API renvoie toute la journée à chaque appel. Nous calculons un identifiant à partir du satellite, de la position, de la date et de l'heure : une même détection garde toujours le même identifiant, et Spark peut retirer les doublons.
- **Les données en retard.** La NASA publie les détections plusieurs heures après le passage du satellite. Nos fenêtres utilisent donc l'heure du passage, et Spark accepte jusqu'à 2 jours de retard.
- **Les lignes perdues en batch.** Quand un gros CSV est découpé, seul le premier morceau contient l'en-tête. Spark supprimait quand même la première ligne de chaque morceau. Nous gérons maintenant l'en-tête nous-mêmes.
- **Les versions Python.** Une bibliothèque installait numpy 2, incompatible avec le pandas de l'image Spark. Nous avons bloqué numpy en version 1.

## Limites et améliorations possibles

- Les fichiers de la NASA arrivent plusieurs heures après le passage du satellite : notre « temps réel » dépend de ce délai.
- HDFS et Kafka tournent sur une seule machine, sans réplication : c'est suffisant pour un projet de cours, pas pour une vraie production.
- Un satellite détecte des points chauds, pas toujours des incendies : une usine ou un volcan peut apparaître dans les données.

## En savoir plus

- [Architecture](docs/architecture.md)
- [Partie batch](docs/batch.md)
- [Partie temps réel](docs/realtime.md)
- [Membres du groupe](members.md)

Source des données : [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/).
