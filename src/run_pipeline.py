"""Orchestrateur principal du pipeline Big Data NoSQL (Bronze -> Silver -> Gold)."""

import time
from typing import Any

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from src.analytics_report import build_analytics_report, print_report
from src.bronze_ingest import run_bronze_ingestion
from src.config import PipelineConfig, get_config
from src.generate_data import run_generation
from src.gold_aggregate import run_gold_aggregations
from src.silver_transform import run_silver_transformation


def wait_for_mongo(client: MongoClient[Any], retries: int = 15, delay_sec: float = 2.0) -> None:
    """Attend que le serveur MongoDB réponde au ping avant de lancer le pipeline."""
    for attempt in range(1, retries + 1):
        try:
            client.admin.command("ping")
            return
        except PyMongoError as exc:
            if attempt == retries:
                raise RuntimeError("Impossible de joindre MongoDB après plusieurs tentatives.") from exc
            print(f"[INIT] En attente de MongoDB ({attempt}/{retries})...")
            time.sleep(delay_sec)


def execute_pipeline(config: PipelineConfig | None = None) -> dict[str, Any]:
    """Exécute les 5 étapes du pipeline et retourne les métriques."""
    cfg = config or get_config()
    started = time.perf_counter()

    print("[1/5] Génération des données brutes e-commerce...")
    gen_stats = run_generation(cfg)
    print(f"      -> {gen_stats}")

    client: MongoClient[Any] = MongoClient(cfg.mongo_uri, serverSelectionTimeoutMS=3000)
    try:
        wait_for_mongo(client)
        db = client[cfg.db_name]

        print("[2/5] Couche BRONZE : ingestion vers MongoDB...")
        bronze_stats = run_bronze_ingestion(db, config=cfg)
        print(f"      -> {bronze_stats}")

        print("[3/5] Couche SILVER : nettoyage, validation, dénormalisation & indexation...")
        silver_stats = run_silver_transformation(db, config=cfg)
        print(f"      -> {silver_stats}")

        print("[4/5] Couche GOLD : agrégations analytiques MongoDB...")
        gold_stats = run_gold_aggregations(db)
        print(f"      -> {gold_stats}")

        print("[5/5] Génération du rapport analytique...")
        report = build_analytics_report(db)
        print_report(report)
    finally:
        client.close()

    elapsed = round(time.perf_counter() - started, 2)
    print(f"[DONE] Pipeline exécuté avec succès en {elapsed}s.")
    return {
        "generation": gen_stats,
        "bronze": bronze_stats,
        "silver": silver_stats,
        "gold": gold_stats,
        "elapsed_seconds": elapsed,
    }


if __name__ == "__main__":
    execute_pipeline()
