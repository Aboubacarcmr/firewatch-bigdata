"""Lecture des résultats du batch et du streaming pour le dashboard.

Le dashboard lit HDFS par son API HTTP (WebHDFS) : pas besoin de Spark pour afficher.
Si WEBHDFS_URL est vide, DATA_ROOT est lu comme un dossier local (tests sans HDFS).
"""

import io
import os
from pathlib import Path

import pandas as pd
import requests
import streamlit as st

WEBHDFS_URL = os.getenv("WEBHDFS_URL", "http://namenode:9870").rstrip("/")
DATA_ROOT = os.getenv("DATA_ROOT", "/firewatch").rstrip("/")
STREAM_DIR = f"{DATA_ROOT}/processed/stream"
BATCH_DIR = f"{DATA_ROOT}/processed/batch"


def list_dir(path):
    """Contenu d'un dossier : liste de (nom, date de modification UTC)."""
    if not WEBHDFS_URL:
        folder = Path(path)
        files = folder.iterdir() if folder.is_dir() else []
        return [(f.name, pd.Timestamp(f.stat().st_mtime, unit="s")) for f in files]

    response = requests.get(f"{WEBHDFS_URL}/webhdfs/v1{path}", params={"op": "LISTSTATUS"}, timeout=10)
    if response.status_code == 404:  # le streaming n'a encore rien écrit
        return []
    response.raise_for_status()
    files = response.json()["FileStatuses"]["FileStatus"]
    return [(f["pathSuffix"], pd.Timestamp(f["modificationTime"], unit="ms")) for f in files]


def folder_summary(path):
    """Nombre de fichiers et taille totale d'un dossier, ou None s'il n'existe pas."""
    if not WEBHDFS_URL:
        if not Path(path).is_dir():
            return None
        sizes = [f.stat().st_size for f in Path(path).rglob("*") if f.is_file()]
        return len(sizes), sum(sizes)

    response = requests.get(f"{WEBHDFS_URL}/webhdfs/v1{path}",
                            params={"op": "GETCONTENTSUMMARY"}, timeout=10)
    if response.status_code == 404:
        return None
    response.raise_for_status()
    summary = response.json()["ContentSummary"]
    return summary["fileCount"], summary["length"]


@st.cache_data(max_entries=5000, show_spinner=False)
def read_parquet(path):
    """Un fichier Parquet écrit par Spark ne change plus : on peut le garder en cache."""
    if not WEBHDFS_URL:
        return pd.read_parquet(io.BytesIO(Path(path).read_bytes()))
    response = requests.get(f"{WEBHDFS_URL}/webhdfs/v1{path}", params={"op": "OPEN"}, timeout=30)
    response.raise_for_status()
    return pd.read_parquet(io.BytesIO(response.content))


def read_folders(folders):
    frames = []
    for folder in folders:
        for name, _ in list_dir(folder):
            if not name.endswith(".parquet") or name.startswith(("_", ".")):
                continue
            try:
                frames.append(read_parquet(f"{folder}/{name}"))
            except (ValueError, OSError):
                # Fichier en cours d'écriture ou tout juste remplacé : lu au prochain passage.
                continue
    frames = [frame for frame in frames if not frame.empty]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def load_events(since):
    """Détections dont le passage satellite est postérieur à « since » (UTC)."""
    first_day = since.strftime("%Y-%m-%d")
    root = f"{STREAM_DIR}/events"
    days = [name for name, _ in list_dir(root) if name.startswith("acq_date=")]
    events = read_folders(f"{root}/{day}" for day in days if day.split("=")[1] >= first_day)
    if events.empty:
        return events
    return events[events["event_time"] >= since].drop_duplicates("event_id")


def load_windows(since):
    """Fenêtres de 10 minutes, en gardant la dernière mise à jour de chacune."""
    root = f"{STREAM_DIR}/agg_10min"
    # Un batch écrit avant « since » ne peut pas contenir de fenêtre plus récente.
    batches = [name for name, modified in list_dir(root)
               if name.startswith("batch_id=") and modified >= since]
    windows = read_folders(f"{root}/{batch}" for batch in batches)
    if windows.empty:
        return windows
    latest = windows.sort_values("updated_at").drop_duplicates("window_start", keep="last")
    return latest[latest["window_start"] >= since].sort_values("window_start")


def load_batch(table):
    """Table calculée par le batch : daily, monthly ou geographic_cells."""
    return read_folders([f"{BATCH_DIR}/{table}"])
