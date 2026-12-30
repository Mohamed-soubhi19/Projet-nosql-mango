"""Couche Bronze : ingestion en masse des données brutes vers MongoDB."""

from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any, Iterable

from pymongo.database import Database

from src.config import DATA_RAW_DIR, PipelineConfig, get_config


def _chunked(records: list[dict[str, Any]], size: int) -> Iterable[list[dict[str, Any]]]:
    for start in range(0, len(records), size):
        yield records[start : start + size]


def _load_json(path: Path) -> list[dict[str, Any]]:
    return json.loads(path.read_text(encoding="utf-8"))


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            stripped = line.strip()
            if stripped:
                rows.append(json.loads(stripped))
    return rows


def _ingest_collection(
    db: Database[Any],
    collection_name: str,
    records: list[dict[str, Any]],
    source_file: str,
    batch_size: int,
) -> int:
    """Remplace le contenu brut et insère par lots avec métadonnées d'ingestion."""
    collection = db[collection_name]
    collection.drop()

    ingested_at = datetime.now(timezone.utc).isoformat()
    enriched = [
        {**doc, "_bronze_meta": {"source_file": source_file, "ingested_at": ingested_at}}
        for doc in records
    ]

    inserted = 0
    for batch in _chunked(enriched, batch_size):
        result = collection.insert_many(batch, ordered=False)
        inserted += len(result.inserted_ids)
    return inserted


def run_bronze_ingestion(
    db: Database[Any],
    raw_dir: Path | None = None,
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Ingère les fichiers bruts (clients, produits, commandes) dans MongoDB."""
    cfg = config or get_config()
    source_dir = raw_dir or DATA_RAW_DIR

    customers = _load_json(source_dir / "customers.json")
    products = _load_json(source_dir / "products.json")
    orders = _load_jsonl(source_dir / "orders_raw.jsonl")

    return {
        "raw_customers": _ingest_collection(
            db, "raw_customers", customers, "customers.json", cfg.batch_size
        ),
        "raw_products": _ingest_collection(
            db, "raw_products", products, "products.json", cfg.batch_size
        ),
        "raw_orders": _ingest_collection(
            db, "raw_orders", orders, "orders_raw.jsonl", cfg.batch_size
        ),
    }
