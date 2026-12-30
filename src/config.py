"""Configuration centralisée du pipeline Big Data NoSQL (MongoDB)."""

from dataclasses import dataclass
import os
from pathlib import Path


BASE_DIR = Path(__file__).resolve().parent.parent
DATA_RAW_DIR = Path(os.getenv("DATA_RAW_DIR", BASE_DIR / "data" / "raw"))
DATA_OUTPUT_DIR = Path(os.getenv("DATA_OUTPUT_DIR", BASE_DIR / "data" / "output"))


@dataclass(frozen=True)
class PipelineConfig:
    """Paramètres de connexion MongoDB et de volumétrie du pipeline."""

    mongo_uri: str = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
    db_name: str = os.getenv("MONGO_DB", "ecommerce_bigdata")
    num_customers: int = int(os.getenv("NUM_CUSTOMERS", "500"))
    num_products: int = int(os.getenv("NUM_PRODUCTS", "80"))
    num_orders: int = int(os.getenv("NUM_ORDERS", "5000"))
    batch_size: int = int(os.getenv("BATCH_SIZE", "1000"))
    random_seed: int = int(os.getenv("RANDOM_SEED", "42"))


def get_config() -> PipelineConfig:
    """Retourne la configuration courante lue depuis l'environnement."""
    return PipelineConfig(
        mongo_uri=os.getenv("MONGO_URI", "mongodb://localhost:27017/"),
        db_name=os.getenv("MONGO_DB", "ecommerce_bigdata"),
        num_customers=int(os.getenv("NUM_CUSTOMERS", "500")),
        num_products=int(os.getenv("NUM_PRODUCTS", "80")),
        num_orders=int(os.getenv("NUM_ORDERS", "5000")),
        batch_size=int(os.getenv("BATCH_SIZE", "1000")),
        random_seed=int(os.getenv("RANDOM_SEED", "42")),
    )
