"""Couche Gold : agrégations analytiques via le MongoDB Aggregation Framework."""

from typing import Any

from pymongo.database import Database


GOLD_PIPELINES: dict[str, list[dict[str, Any]]] = {
    "kpi_daily_sales": [
        {"$match": {"status": "completed"}},
        {
            "$group": {
                "_id": "$order_date",
                "total_revenue": {"$sum": "$total_amount"},
                "orders_count": {"$sum": 1},
                "items_sold": {"$sum": "$items_count"},
                "avg_order_value": {"$avg": "$total_amount"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "order_date": "$_id",
                "total_revenue": {"$round": ["$total_revenue", 2]},
                "orders_count": 1,
                "items_sold": 1,
                "avg_order_value": {"$round": ["$avg_order_value", 2]},
            }
        },
        {"$sort": {"order_date": 1}},
        {"$out": "kpi_daily_sales"},
    ],
    "kpi_category_performance": [
        {"$match": {"status": "completed"}},
        {"$unwind": "$items"},
        {
            "$group": {
                "_id": "$items.category",
                "revenue": {"$sum": "$items.line_total"},
                "units_sold": {"$sum": "$items.quantity"},
                "orders_set": {"$addToSet": "$order_id"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "category": "$_id",
                "revenue": {"$round": ["$revenue", 2]},
                "units_sold": 1,
                "orders_count": {"$size": "$orders_set"},
            }
        },
        {"$sort": {"revenue": -1}},
        {"$out": "kpi_category_performance"},
    ],
    "kpi_customer_rfm": [
        {"$match": {"status": "completed"}},
        {
            "$group": {
                "_id": "$customer.customer_id",
                "full_name": {"$first": "$customer.full_name"},
                "city": {"$first": "$customer.city"},
                "segment": {"$first": "$customer.segment"},
                "frequency": {"$sum": 1},
                "monetary": {"$sum": "$total_amount"},
                "last_order_date": {"$max": "$order_date"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "customer_id": "$_id",
                "full_name": 1,
                "city": 1,
                "segment": 1,
                "frequency": 1,
                "monetary": {"$round": ["$monetary", 2]},
                "last_order_date": 1,
                "loyalty_tier": {
                    "$switch": {
                        "branches": [
                            {"case": {"$gte": ["$monetary", 3000]}, "then": "VIP"},
                            {"case": {"$gte": ["$monetary", 1200]}, "then": "Fidèle"},
                        ],
                        "default": "Standard",
                    }
                },
            }
        },
        {"$sort": {"monetary": -1}},
        {"$out": "kpi_customer_rfm"},
    ],
    "kpi_city_sales": [
        {"$match": {"status": "completed"}},
        {
            "$group": {
                "_id": {"city": "$customer.city", "country": "$customer.country"},
                "revenue": {"$sum": "$total_amount"},
                "orders_count": {"$sum": 1},
            }
        },
        {
            "$project": {
                "_id": 0,
                "city": "$_id.city",
                "country": "$_id.country",
                "revenue": {"$round": ["$revenue", 2]},
                "orders_count": 1,
            }
        },
        {"$sort": {"revenue": -1}},
        {"$out": "kpi_city_sales"},
    ],
    "kpi_top_products": [
        {"$match": {"status": "completed"}},
        {"$unwind": "$items"},
        {
            "$group": {
                "_id": {
                    "product_id": "$items.product_id",
                    "product_name": "$items.product_name",
                    "category": "$items.category",
                },
                "revenue": {"$sum": "$items.line_total"},
                "units_sold": {"$sum": "$items.quantity"},
            }
        },
        {
            "$project": {
                "_id": 0,
                "product_id": "$_id.product_id",
                "product_name": "$_id.product_name",
                "category": "$_id.category",
                "revenue": {"$round": ["$revenue", 2]},
                "units_sold": 1,
            }
        },
        {"$sort": {"revenue": -1}},
        {"$limit": 20},
        {"$out": "kpi_top_products"},
    ],
}


def run_gold_aggregations(db: Database[Any]) -> dict[str, int]:
    """Exécute tous les pipelines d'agrégation MongoDB pour alimenter la couche Gold."""
    orders_col = db["orders_clean"]
    counts: dict[str, int] = {}

    for target_collection, pipeline in GOLD_PIPELINES.items():
        list(orders_col.aggregate(pipeline, allowDiskUse=True))
        counts[target_collection] = db[target_collection].count_documents({})

    return counts
