# Architecture

```mermaid
flowchart LR
    A["Fichiers NASA historiques"] --> B["Volume data/raw"]
    B --> C["HDFS"]
    D["Flux FIRMS temps réel"] --> E["Kafka"]
    C --> F["Spark batch"]
    E --> G["Spark Streaming"]
    F --> H["Données préparées"]
    G --> H
    H --> I["Dashboard"]
```

Les choix faits en groupe sont :

- **Topic Kafka :** `fire-events`, avec un message JSON par détection.
- **Format commun :** le batch et le streaming produisent les mêmes champs, décrits dans [realtime.md](realtime.md#format-des-événements).
- **Indicateurs :** nombre de détections et puissance des feux (FRP), par jour, mois et zone pour l'historique, et par fenêtre de 10 minutes pour le temps réel.
- **Dashboard :** Streamlit, qui lit dans HDFS les résultats du batch et du streaming.
