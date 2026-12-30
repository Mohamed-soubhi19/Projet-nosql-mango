"""Générateur de données synthétiques e-commerce avec anomalies réalistes."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
from typing import Any

from src.config import DATA_RAW_DIR, PipelineConfig, get_config


CITIES = [
    ("Casablanca", "Maroc"),
    ("Rabat", "Maroc"),
    ("Marrakech", "Maroc"),
    ("Tanger", "Maroc"),
    ("Fès", "Maroc"),
    ("Agadir", "Maroc"),
    ("Paris", "France"),
    ("Lyon", "France"),
]

CATEGORIES = {
    "Électronique": ["Smartphone", "Casque Audio", "Montre Connectée", "Tablette", "Écran 4K"],
    "Informatique": ["Laptop Pro", "Clavier Mécanique", "Souris Sans Fil", "SSD 1To", "Webcam HD"],
    "Maison": ["Cafetière", "Aspirateur Robot", "Lampe LED", "Purificateur", "Bouilloire"],
    "Mode": ["Veste Sport", "Baskets Running", "Sac à Dos", "Lunettes Soleil", "Montre Classique"],
    "Sport": ["Tapis Yoga", "Haltères", "Vélo Appartement", "Gourde Isotherme", "Corde à Sauter"],
}

BRANDS = ["TechNova", "AtlasGear", "UrbanPulse", "HomeZen", "ProActive"]
PAYMENT_METHODS = ["card", "cash_on_delivery", "paypal", "bank_transfer"]
SEGMENTS = ["standard", "premium", "student"]


def generate_customers(rng: random.Random, count: int) -> list[dict[str, Any]]:
    """Génère une liste de clients e-commerce."""
    base_date = datetime(2024, 1, 1, tzinfo=timezone.utc)
    customers: list[dict[str, Any]] = []
    for idx in range(1, count + 1):
        city, country = rng.choice(CITIES)
        signup = base_date + timedelta(days=rng.randint(0, 700))
        customers.append(
            {
                "customer_id": f"CUST-{idx:05d}",
                "full_name": f"Client {idx:04d}",
                "email": f"  Client.{idx}@Example.COM ",
                "city": city,
                "country": country,
                "segment": rng.choices(SEGMENTS, weights=[0.65, 0.2, 0.15])[0],
                "signup_date": signup.strftime("%Y-%m-%d"),
            }
        )
    return customers


def generate_products(rng: random.Random, count: int) -> list[dict[str, Any]]:
    """Génère le catalogue de produits."""
    products: list[dict[str, Any]] = []
    cat_names = list(CATEGORIES.keys())
    for idx in range(1, count + 1):
        category = cat_names[(idx - 1) % len(cat_names)]
        base_name = rng.choice(CATEGORIES[category])
        brand = rng.choice(BRANDS)
        price = round(rng.uniform(15.0, 1200.0), 2)
        products.append(
            {
                "product_id": f"PROD-{idx:04d}",
                "name": f"{brand} {base_name} #{idx}",
                "category": category,
                "brand": brand,
                "unit_price": price,
                "stock": rng.randint(0, 300),
            }
        )
    return products


def generate_orders(
    rng: random.Random,
    customers: list[dict[str, Any]],
    products: list[dict[str, Any]],
    count: int,
) -> list[dict[str, Any]]:
    """Génère des commandes brutes au format JSONL incluant ~4% d'anomalies."""
    end_date = datetime(2026, 12, 30, 12, 0, tzinfo=timezone.utc)
    orders: list[dict[str, Any]] = []

    for idx in range(1, count + 1):
        cust = rng.choice(customers)
        order_dt = end_date - timedelta(
            days=rng.randint(0, 180),
            hours=rng.randint(0, 23),
            minutes=rng.randint(0, 59),
        )
        num_items = rng.randint(1, 4)
        chosen_products = rng.sample(products, k=min(num_items, len(products)))

        items = [
            {
                "product_id": prod["product_id"],
                "quantity": rng.randint(1, 3),
                "unit_price": prod["unit_price"],
            }
            for prod in chosen_products
        ]

        status = rng.choices(
            ["completed", "COMPLETED", "pending", "cancelled"],
            weights=[0.72, 0.08, 0.1, 0.1],
        )[0]

        order = {
            "order_id": f"ORD-{idx:06d}",
            "customer_id": cust["customer_id"],
            "order_timestamp": order_dt.isoformat(),
            "status": status,
            "payment_method": rng.choice(PAYMENT_METHODS),
            "items": items,
            "discount_pct": rng.choices([0, 5, 10, 15], weights=[0.7, 0.15, 0.1, 0.05])[0],
        }

        # Injection volontaire d'anomalies pour tester l'étape Silver
        anomaly_roll = rng.random()
        if anomaly_roll < 0.015 and orders:
            # Doublon d'order_id
            order["order_id"] = orders[-1]["order_id"]
        elif anomaly_roll < 0.028:
            # Quantité négative invalide
            order["items"][0]["quantity"] = -2
        elif anomaly_roll < 0.038:
            # Date corrompue
            order["order_timestamp"] = "INVALID_DATE"
        elif anomaly_roll < 0.045:
            # Panier vide
            order["items"] = []

        orders.append(order)

    return orders


def _write_json(path: Path, data: list[dict[str, Any]]) -> None:
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def _write_jsonl(path: Path, data: list[dict[str, Any]]) -> None:
    with path.open("w", encoding="utf-8") as handle:
        for row in data:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def run_generation(config: PipelineConfig | None = None, output_dir: Path | None = None) -> dict[str, int]:
    """Génère tous les jeux de données bruts sur disque."""
    cfg = config or get_config()
    target_dir = output_dir or DATA_RAW_DIR
    target_dir.mkdir(parents=True, exist_ok=True)

    rng = random.Random(cfg.random_seed)
    customers = generate_customers(rng, cfg.num_customers)
    products = generate_products(rng, cfg.num_products)
    orders = generate_orders(rng, customers, products, cfg.num_orders)

    _write_json(target_dir / "customers.json", customers)
    _write_json(target_dir / "products.json", products)
    _write_jsonl(target_dir / "orders_raw.jsonl", orders)

    return {
        "customers": len(customers),
        "products": len(products),
        "orders": len(orders),
    }


if __name__ == "__main__":
    stats = run_generation()
    print(f"[GENERATE] Données générées : {stats}")
