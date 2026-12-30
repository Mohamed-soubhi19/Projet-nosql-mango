# Projet Big Data NoSQL — Pipeline E-Commerce avec MongoDB & Docker Compose

Pipeline ETL/ELT complet basé sur l'architecture **Medallion (Bronze → Silver → Gold)** utilisant **MongoDB (NoSQL orienté documents)**, **Python (`pymongo`)** et **Docker Compose**.

## Architecture du Pipeline

```text
[Générateur JSON/JSONL]
        │
        ▼
┌───────────────────┐
│  1. Couche BRONZE │  raw_customers, raw_products, raw_orders
│  (Ingestion brute)│  + métadonnées (_bronze_meta: source_file, ingested_at)
└─────────┬─────────┘
          │
          ▼
┌───────────────────┐
│  2. Couche SILVER │  customers, products, orders_clean, rejected_orders
│  (Nettoyage &     │  • Déduplication par order_id
│   Modèle NoSQL)   │  • Validation qualité (rejets tracés dans rejected_orders)
│                   │  • Dénormalisation contrôlée (client + items imbriqués)
│                   │  • Indexation (order_id, order_date, status, category)
└─────────┬─────────┘
          │
          ▼
┌───────────────────┐
│  3. Couche GOLD   │  Aggregation Framework ($match, $unwind, $group, $out)
│  (KPIs Analytics) │  • kpi_daily_sales
│                   │  • kpi_category_performance
│                   │  • kpi_customer_rfm (segmentation VIP / Fidèle / Standard)
│                   │  • kpi_city_sales
│                   │  • kpi_top_products
└───────────────────┘
```

## Structure du Projet

```text
projet-bigdata-nosql-mongodb/
├── docker-compose.yml          # MongoDB 7 + Mongo Express + Pipeline Runner
├── Dockerfile                  # Image Python du pipeline
├── requirements.txt            # Dépendances Python (pymongo)
├── .env.example                # Variables d'environnement configurables
├── mongo-init/
│   └── init.js                 # Initialisation des collections MongoDB
├── queries/
│   └── mongosh_examples.js     # Requêtes mongosh (index, explain, agrégations)
├── src/
│   ├── config.py               # Configuration centralisée
│   ├── generate_data.py        # Génération de données e-commerce + anomalies
│   ├── bronze_ingest.py        # Ingestion par lots (insert_many) vers Bronze
│   ├── silver_transform.py     # Nettoyage, dénormalisation et indexation
│   ├── gold_aggregate.py       # Pipelines d'agrégation MongoDB vers Gold
│   ├── analytics_report.py     # Rapport console + export JSON (data/output/report.json)
│   └── run_pipeline.py         # Orchestrateur complet
└── tests/
    └── test_pipeline.py        # Tests unitaires et bout-en-bout
```

## Lancer le Pipeline avec Docker Compose

1. Ouvrir un terminal dans le dossier du projet :
   ```bash
   cd projet-bigdata-nosql-mongodb
   ```
2. Démarrer les services et exécuter le pipeline :
   ```bash
   docker compose up --build
   ```
3. Consulter les résultats :
   - **Logs du pipeline** : le rapport complet s'affiche dans le terminal (`bigdata-pipeline-runner`).
   - **Interface Web Mongo Express** : [http://localhost:8081](http://localhost:8081) pour explorer les bases et collections.
   - **Fichier rapport JSON** : `data/output/report.json`.
   - **Shell MongoDB (`mongosh`)** :
     ```bash
     docker exec -it bigdata-mongodb mongosh ecommerce_bigdata
     ```
4. Relancer uniquement le pipeline sans recréer MongoDB :
   ```bash
   docker compose run --rm pipeline-runner
   ```
5. Arrêter et supprimer les conteneurs (et les volumes si besoin avec `-v`) :
   ```bash
   docker compose down
   ```

## Lancer les Tests en Local (Python)

```bash
python -m unittest discover -s tests -v
```
