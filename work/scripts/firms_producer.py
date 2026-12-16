"""Producteur FireWatch : détections NASA FIRMS -> topic Kafka « fire-events ».

Deux modes :
  --mode api   interroge l'API FIRMS à intervalles réguliers (clé FIRMS_MAP_KEY) ;
  --mode demo  rejoue le petit fichier work/demo/fires_demo.csv, sans Internet.

Exemples :
  python firms_producer.py --mode demo --once
  python firms_producer.py --mode api --interval 600 --zone=-10,35,30,60
"""

import argparse
import csv
import hashlib
import io
import json
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

API_URL = "https://firms.modaps.eosdis.nasa.gov/api/area/csv"
DEFAULT_SOURCES = "VIIRS_NOAA20_NRT,VIIRS_NOAA21_NRT,VIIRS_SNPP_NRT"
DEMO_FILE = Path(__file__).resolve().parent.parent / "demo" / "fires_demo.csv"

# Les fichiers FIRMS n'utilisent pas toujours le même code pour un satellite.
SATELLITES = {
    "N": "Suomi-NPP",
    "N20": "NOAA-20",
    "1": "NOAA-20",
    "N21": "NOAA-21",
    "2": "NOAA-21",
    "A": "Aqua",
    "T": "Terra",
}
CONFIDENCE_LABELS = {"l": "low", "n": "nominal", "h": "high"}

log = logging.getLogger("firms_producer")


class FirmsError(Exception):
    """L'API FIRMS n'a pas renvoyé de données exploitables."""


# --------------------------------------------------------------------------
# Passage d'une ligne CSV FIRMS au schéma commun
# --------------------------------------------------------------------------
def normalize_confidence(value):
    """VIIRS donne low/nominal/high, MODIS un pourcentage : on garde 3 niveaux."""
    value = str(value or "").strip().lower()
    if value.isdigit():
        percent = int(value)
        if percent < 30:
            return "low"
        return "nominal" if percent < 80 else "high"
    return CONFIDENCE_LABELS.get(value, value)


def make_event_id(satellite, latitude, longitude, acq_date, acq_time):
    """Même détection = même identifiant, quel que soit le moment de lecture."""
    key = f"{satellite}|{latitude:.5f}|{longitude:.5f}|{acq_date}|{acq_time}"
    return hashlib.sha256(key.encode("utf-8")).hexdigest()


def to_event(row, source):
    """Convertit une ligne CSV en événement. Lève ValueError/KeyError si invalide."""
    latitude = float(row["latitude"])
    longitude = float(row["longitude"])
    acq_date = row["acq_date"].strip()
    acq_time = row["acq_time"].strip().zfill(4)
    datetime.strptime(acq_date + acq_time, "%Y-%m-%d%H%M")  # contrôle du format
    satellite = SATELLITES.get(row["satellite"].strip(), row["satellite"].strip())
    # La température s'appelle bright_ti4 pour VIIRS et brightness pour MODIS.
    brightness = row.get("bright_ti4") or row["brightness"]

    return {
        "event_id": make_event_id(satellite, latitude, longitude, acq_date, acq_time),
        "source": source,
        "satellite": satellite,
        "latitude": latitude,
        "longitude": longitude,
        "acq_date": acq_date,
        "acq_time": acq_time,
        "brightness": float(brightness),
        "confidence": normalize_confidence(row["confidence"]),
        "frp": float(row["frp"]),
        "ingestion_ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def rows_to_events(rows, source):
    events, rejected = [], 0
    for row in rows:
        try:
            events.append(to_event(row, source))
        except (KeyError, ValueError, AttributeError, TypeError):
            rejected += 1
    if rejected:
        log.warning("%s : %d ligne(s) illisible(s) ignorée(s)", source, rejected)
    return events


# --------------------------------------------------------------------------
# Sources de données
# --------------------------------------------------------------------------
def fetch_api(map_key, source, zone, days):
    """Télécharge les détections récentes. La clé n'apparaît jamais dans les logs."""
    url = f"{API_URL}/{map_key}/{source}/{zone}/{days}"
    try:
        response = requests.get(url, timeout=60)
    except requests.RequestException as error:
        # Le message d'origine contient l'URL, donc la clé : on ne le recopie pas.
        raise FirmsError(f"API injoignable ({type(error).__name__})") from None
    if response.status_code != 200:
        raise FirmsError(f"réponse HTTP {response.status_code} (clé ou paramètres à vérifier)")
    if not response.text.startswith("latitude,"):
        # En cas d'erreur, FIRMS peut répondre par une phrase au lieu d'un CSV.
        message = response.text.strip()[:120].replace(map_key, "***")
        raise FirmsError(f"réponse inattendue : {message!r}")
    return rows_to_events(csv.DictReader(io.StringIO(response.text)), source)


def load_demo():
    """Lit le jeu de démonstration et le redate pour qu'il paraisse récent.

    La colonne minutes_ago indique l'ancienneté de la détection à l'envoi.
    Les événements portent la source DEMO pour ne pas être pris pour de vrais feux.
    """
    now = datetime.now(timezone.utc)
    with open(DEMO_FILE, newline="", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    for row in rows:
        moment = now - timedelta(minutes=int(row["minutes_ago"]))
        row["acq_date"] = moment.strftime("%Y-%m-%d")
        row["acq_time"] = moment.strftime("%H%M")
    return rows_to_events(rows, "DEMO")


# --------------------------------------------------------------------------
# Envoi dans Kafka
# --------------------------------------------------------------------------
def create_producer(bootstrap):
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    )


def publish(producer, topic, events, seen):
    """Envoie les événements pas encore vus par ce producteur."""
    futures = []
    for event in events:
        if event["event_id"] in seen:
            continue
        # La clé Kafka garde une même détection dans une même partition.
        futures.append((event, producer.send(topic, key=event["event_id"], value=event)))
    producer.flush(timeout=60)
    for event, future in futures:
        future.get(timeout=60)  # lève une erreur si Kafka a refusé le message
        seen[event["event_id"]] = event["acq_date"]
    return len(futures)


def publish_bad_events(producer, topic, events):
    """Mode démo : ajoute doublons et messages invalides pour tester le streaming."""
    duplicates = events[:5]
    invalid = [
        {"message": "ceci n'est pas une détection"},
        {**events[0], "event_id": "demo-latitude-invalide", "latitude": 123.0},
        {**events[0], "event_id": "demo-sans-frp", "frp": None},
    ]
    for event in duplicates + invalid:
        producer.send(topic, key=event.get("event_id", "invalide"), value=event)
    producer.flush(timeout=60)
    log.info("Démo : %d doublons et %d messages invalides ajoutés", len(duplicates), len(invalid))


def forget_old(seen, days):
    """Évite que la mémoire des identifiants grossisse sans fin."""
    limit = (datetime.now(timezone.utc) - timedelta(days=days + 1)).strftime("%Y-%m-%d")
    for event_id in [key for key, acq_date in seen.items() if acq_date < limit]:
        del seen[event_id]


# --------------------------------------------------------------------------
# Boucle principale
# --------------------------------------------------------------------------
def collect(args, map_key):
    if args.mode == "demo":
        return load_demo()
    events = []
    for source in args.sources.split(","):
        source = source.strip()
        try:
            found = fetch_api(map_key, source, args.zone, args.days)
            log.info("%s : %d détection(s) reçue(s)", source, len(found))
            events.extend(found)
        except FirmsError as error:
            # Une source en panne ne bloque pas les autres ; nouvel essai au tour suivant.
            log.error("%s : %s. Le mode --mode demo fonctionne sans l'API.", source, error)
    return events


def parse_args():
    parser = argparse.ArgumentParser(description="Publie les détections FIRMS dans Kafka")
    parser.add_argument("--mode", choices=["api", "demo"], default="api")
    parser.add_argument("--once", action="store_true", help="un seul envoi puis arrêt")
    parser.add_argument("--interval", type=int, default=600, help="secondes entre deux lectures")
    parser.add_argument("--sources", default=DEFAULT_SOURCES)
    parser.add_argument("--zone", default="world", help="world ou ouest,sud,est,nord")
    parser.add_argument("--days", type=int, choices=range(1, 6), default=1)
    parser.add_argument("--topic", default="fire-events")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "kafka:9092"))
    return parser.parse_args()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    args = parse_args()
    map_key = os.getenv("FIRMS_MAP_KEY", "").strip()
    if args.mode == "api" and not map_key:
        raise SystemExit("FIRMS_MAP_KEY est vide : compléter .env ou utiliser --mode demo.")

    producer = create_producer(args.bootstrap)
    seen = {}
    try:
        while True:
            events = collect(args, map_key)
            sent = publish(producer, args.topic, events, seen)
            log.info("%d nouvel(s) événement(s) envoyé(s) dans %s", sent, args.topic)
            if args.mode == "demo" and events:
                publish_bad_events(producer, args.topic, events)
            if args.once:
                break
            forget_old(seen, args.days)
            time.sleep(args.interval)
    except KeyboardInterrupt:
        log.info("Arrêt demandé")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
