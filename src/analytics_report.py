"""Génération du rapport analytique final depuis les collections Gold MongoDB."""

import json
from pathlib import Path
from typing import Any

from pymongo import DESCENDING
from pymongo.database import Database

from src.config import DATA_OUTPUT_DIR


def build_analytics_report(db: Database[Any], output_dir: Path | None = None) -> dict[str, Any]:
    """Interroge la couche Gold, sauvegarde un JSON et retourne le résumé."""
    target_dir = output_dir or DATA_OUTPUT_DIR
    target_dir.mkdir(parents=True, exist_ok=True)

    daily_docs = list(db["kpi_daily_sales"].find({}, {"_id": 0}))
    total_revenue = round(sum(doc["total_revenue"] for doc in daily_docs), 2)
    total_completed_orders = sum(doc["orders_count"] for doc in daily_docs)
    avg_basket = round(total_revenue / total_completed_orders, 2) if total_completed_orders else 0.0

    categories = list(db["kpi_category_performance"].find({}, {"_id": 0}).sort("revenue", DESCENDING))
    top_cities = list(db["kpi_city_sales"].find({}, {"_id": 0}).sort("revenue", DESCENDING).limit(5))
    top_products = list(db["kpi_top_products"].find({}, {"_id": 0}).sort("revenue", DESCENDING).limit(5))
    top_customers = list(db["kpi_customer_rfm"].find({}, {"_id": 0}).sort("monetary", DESCENDING).limit(5))

    tier_pipeline = [
        {"$group": {"_id": "$loyalty_tier", "count": {"$sum": 1}, "revenue": {"$sum": "$monetary"}}},
        {"$project": {"_id": 0, "tier": "$_id", "count": 1, "revenue": {"$round": ["$revenue", 2]}}},
        {"$sort": {"revenue": -1}},
    ]
    loyalty_tiers = list(db["kpi_customer_rfm"].aggregate(tier_pipeline))

    rejection_pipeline = [
        {"$group": {"_id": "$reason", "count": {"$sum": 1}}},
        {"$project": {"_id": 0, "reason": "$_id", "count": 1}},
        {"$sort": {"count": -1}},
    ]
    rejections = list(db["rejected_orders"].aggregate(rejection_pipeline))

    report = {
        "summary": {
            "total_revenue": total_revenue,
            "completed_orders": total_completed_orders,
            "average_order_value": avg_basket,
            "active_days": len(daily_docs),
        },
        "categories": categories,
        "top_cities": top_cities,
        "top_products": top_products,
        "top_customers": top_customers,
        "loyalty_tiers": loyalty_tiers,
        "data_quality_rejections": rejections,
    }

    report_path = target_dir / "report.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    return report


def print_report(report: dict[str, Any]) -> None:
    """Affiche un tableau de bord lisible dans la console."""
    s = report["summary"]
    print("\n" + "=" * 60)
    print("RAPPORT ANALYTIQUE BIG DATA NOSQL (MONGODB - GOLD)")
    print("=" * 60)
    print(f"Chiffre d'affaires total : {s['total_revenue']:,.2f} €")
    print(f"Commandes complétées     : {s['completed_orders']}")
    print(f"Panier moyen             : {s['average_order_value']:,.2f} €")
    print(f"Jours d'activité         : {s['active_days']}")

    print("\n--- Performance par Catégorie ---")
    for cat in report["categories"]:
        print(
            f"  - {cat['category']:<15} | CA: {cat['revenue']:>10,.2f} € | Unités: {cat['units_sold']}"
        )

    print("\n--- Top 5 Villes ---")
    for city in report["top_cities"]:
        print(f"  - {city['city']} ({city['country']}): {city['revenue']:,.2f} € ({city['orders_count']} cmd)")

    print("\n--- Segmentation Fidélité (RFM) ---")
    for tier in report["loyalty_tiers"]:
        print(f"  - {tier['tier']:<10} : {tier['count']} clients | CA: {tier['revenue']:,.2f} €")

    print("\n--- Rejets Qualité (Couche Silver) ---")
    for rej in report["data_quality_rejections"]:
        print(f"  - {rej['reason']:<20} : {rej['count']} documents")
    print("=" * 60 + "\n")
