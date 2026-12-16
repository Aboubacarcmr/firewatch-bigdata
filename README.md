# FireWatch

Projet Big Data de groupe sur la surveillance mondiale des incendies de forêt.

Le projet utilisera des données historiques NASA FIRMS/VIIRS stockées dans HDFS, puis un flux d'incendies actifs en temps réel envoyé dans Kafka. Spark servira aux transformations et aux agrégations avant l'affichage dans un dashboard.

Cette première version contient seulement l'architecture de base. Les données et les traitements seront ajoutés après la répartition du travail dans le groupe.

## Lancer l'environnement

```bash
docker compose up -d --build
```

- Spark master : `http://localhost:8080`
- HDFS : `http://localhost:9870`
- JupyterLab : `http://localhost:8888`

Le script `init.sh` prépare le volume local de données. Il sera complété avec les téléchargements NASA quand le périmètre historique sera fixé.
