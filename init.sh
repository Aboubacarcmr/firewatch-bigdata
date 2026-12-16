#!/bin/sh
set -eu

mkdir -p /data/raw/nasa /data/raw/firms /data/processed

echo "Le volume de données FireWatch est prêt."

NASA_DIR=/data/raw/nasa
MANIFEST=${NASA_URLS_FILE:-/data/config/nasa_archive_urls.txt}
DOWNLOAD_NASA=${DOWNLOAD_NASA:-0}
MINIMUM_SIZE_GB=${MINIMUM_SIZE_GB:-2}

if [ ! -f "$MANIFEST" ]; then
  echo "Aucun manifeste d'archives NASA trouvé."
  echo "Copier data/config/nasa_archive_urls.example.txt vers data/config/nasa_archive_urls.txt,"
  echo "puis y ajouter les liens de téléchargement reçus après la demande d'archive FIRMS."
  exit 0
fi

if [ "$DOWNLOAD_NASA" != "1" ]; then
  echo "Le manifeste NASA est présent, mais le téléchargement est désactivé."
  echo "Lancer avec DOWNLOAD_NASA=1 pour télécharger les archives."
  exit 0
fi

mkdir -p "$NASA_DIR"
apk add --no-cache ca-certificates >/dev/null

index=0
sed -e '/^[[:space:]]*#/d' -e '/^[[:space:]]*$/d' "$MANIFEST" | while IFS= read -r download_url; do
  index=$((index + 1))
  clean_url=${download_url%%\?*}
  file_name=$(basename "$clean_url")
  target="$NASA_DIR/$(printf '%05d' "$index")_$file_name"

  if [ -f "$target" ] || [ -f "$target.ok" ]; then
    echo "Déjà présent : $target"
    continue
  fi

  echo "Téléchargement : $file_name"
  wget -c -O "$target.part" "$download_url"
  mv "$target.part" "$target"

  # Spark ne lit pas les .zip : on garde seulement les CSV et un marqueur vide,
  # pour ne pas télécharger l'archive une deuxième fois.
  case "$target" in
    *.zip)
      unzip -o -j "$target" '*.csv' -d "$NASA_DIR"
      rm "$target"
      : > "$target.ok"
      ;;
  esac
done

total_kb=$(du -sk "$NASA_DIR" | awk '{print $1}')
minimum_kb=$(awk -v value="$MINIMUM_SIZE_GB" 'BEGIN { printf "%.0f", value * 1024 * 1024 }')

echo "Taille téléchargée : ${total_kb} Ko"
if [ "$total_kb" -lt "$minimum_kb" ]; then
  echo "Attention : le jeu brut est encore inférieur à ${MINIMUM_SIZE_GB} Go."
  echo "Ajouter davantage d'archives ou augmenter la période choisie."
else
  echo "Taille cible atteinte : au moins ${MINIMUM_SIZE_GB} Go de données brutes."
fi
