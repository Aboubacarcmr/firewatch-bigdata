# Architecture initiale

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

La base contient déjà HDFS, Kafka, un Spark master, un worker et JupyterLab. Les sujets suivants restent volontairement à décider en groupe : le périmètre géographique, la période historique, les topics Kafka, les indicateurs et le choix du dashboard.
