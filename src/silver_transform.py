"""Couche Silver : nettoyage, déduplication, validation et dénormalisation NoSQL."""

from datetime import datetime
from typing import Any

from pymongo import ASCENDING, DESCENDING
from pymongo.database import Database

from src.config import PipelineConfig, get_config


def _parse_iso_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def _clean_customer(doc: dict[str, Any]) -> dict[str, Any]:
    return {
        "customer_id": doc["customer_id"],
        "full_name": str(doc.get("full_name", "")).strip(),
        "email": str(doc.get("email", "")).strip().lower(),
        "city": str(doc.get("city", "Inconnue")).strip(),
        "country": str(doc.get("country", "Inconnu")).strip(),
        "segment": str(doc.get("segment", "standard")).strip().lower(),
        "signup_date": doc.get("signup_date"),
    }


def _clean_product(doc: dict[str, Any]) -> dict[str, Any]:
    return {
        "product_id": doc["product_id"],
        "name": str(doc.get("name", "")).strip(),
        "category": str(doc.get("category", "Autre")).strip(),
        "brand": str(doc.get("brand", "Autre")).strip(),
        "unit_price": round(float(doc.get("unit_price", 0.0)), 2),
        "stock": int(doc.get("stock", 0)),
    }


def _validate_and_enrich_order(
    raw_order: dict[str, Any],
    customers_map: dict[str, dict[str, Any]],
    products_map: dict[str, dict[str, Any]],
    seen_ids: set[str],
) -> tuple[dict[str, Any] | None, str | None]:
    """Valide une commande brute et retourne (doc_enrichi, raison_rejet)."""
    order_id = raw_order.get("order_id")
    if not order_id or not isinstance(order_id, str):
        return None, "missing_order_id"

    if order_id in seen_ids:
        return None, "duplicate_order_id"

    order_dt = _parse_iso_datetime(raw_order.get("order_timestamp"))
    if order_dt is None:
        return None, "invalid_timestamp"

    customer_id = raw_order.get("customer_id")
    customer = customers_map.get(customer_id)
    if customer is None:
        return None, "unknown_customer"

    raw_items = raw_order.get("items")
    if not isinstance(raw_items, list) or not raw_items:
        return None, "empty_items"

    enriched_items: list[dict[str, Any]] = []
    subtotal = 0.0
    for item in raw_items:
        qty = item.get("quantity", 0)
        prod_id = item.get("product_id")
        product = products_map.get(prod_id)
        if product is None:
            return None, "unknown_product"
        if not isinstance(qty, (int, float)) or qty <= 0:
            return None, "invalid_quantity"

        unit_price = float(item.get("unit_price", product["unit_price"]))
        if unit_price <= 0:
            return None, "invalid_price"

        line_total = round(unit_price * int(qty), 2)
        subtotal += line_total
        enriched_items.append(
            {
                "product_id": product["product_id"],
                "product_name": product["name"],
                "category": product["category"],
                "brand": product["brand"],
                "quantity": int(qty),
                "unit_price": round(unit_price, 2),
                "line_total": line_total,
            }
        )

    discount_pct = float(raw_order.get("discount_pct", 0.0) or 0.0)
    discount_pct = max(0.0, min(discount_pct, 100.0))
    total_amount = round(subtotal * (1.0 - discount_pct / 100.0), 2)

    seen_ids.add(order_id)
    return (
        {
            "order_id": order_id,
            "order_timestamp": order_dt,
            "order_date": order_dt.strftime("%Y-%m-%d"),
            "status": str(raw_order.get("status", "pending")).strip().lower(),
            "payment_method": str(raw_order.get("payment_method", "unknown")).strip().lower(),
            "discount_pct": discount_pct,
            "subtotal": round(subtotal, 2),
            "total_amount": total_amount,
            "customer": {
                "customer_id": customer["customer_id"],
                "full_name": customer["full_name"],
                "city": customer["city"],
                "country": customer["country"],
                "segment": customer["segment"],
            },
            "items": enriched_items,
            "items_count": sum(item["quantity"] for item in enriched_items),
        },
        None,
    )


def _insert_in_batches(collection: Any, docs: list[dict[str, Any]], batch_size: int) -> None:
    for start in range(0, len(docs), batch_size):
        collection.insert_many(docs[start : start + batch_size], ordered=False)


def _ensure_silver_indexes(db: Database[Any]) -> None:
    db["customers"].create_index([("customer_id", ASCENDING)], unique=True)
    db["products"].create_index([("product_id", ASCENDING)], unique=True)
    orders_col = db["orders_clean"]
    orders_col.create_index([("order_id", ASCENDING)], unique=True)
    orders_col.create_index([("order_date", DESCENDING), ("status", ASCENDING)])
    orders_col.create_index([("customer.customer_id", ASCENDING)])
    orders_col.create_index([("items.category", ASCENDING)])


def run_silver_transformation(
    db: Database[Any],
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Transforme les collections Bronze en collections Silver propres et indexées."""
    cfg = config or get_config()

    clean_customers = [_clean_customer(c) for c in db["raw_customers"].find({}, {"_id": 0})]
    clean_products = [_clean_product(p) for p in db["raw_products"].find({}, {"_id": 0})]

    customers_map = {c["customer_id"]: c for c in clean_customers}
    products_map = {p["product_id"]: p for p in clean_products}

    seen_order_ids: set[str] = set()
    valid_orders: list[dict[str, Any]] = []
    rejected_orders: list[dict[str, Any]] = []

    for raw_order in db["raw_orders"].find({}, {"_id": 0, "_bronze_meta": 0}):
        clean_doc, reject_reason = _validate_and_enrich_order(
            raw_order, customers_map, products_map, seen_order_ids
        )
        if clean_doc is not None:
            valid_orders.append(clean_doc)
        else:
            rejected_orders.append(
                {
                    "order_id": raw_order.get("order_id"),
                    "reason": reject_reason,
                    "raw_payload": raw_order,
                }
            )

    for col_name in ("customers", "products", "orders_clean", "rejected_orders"):
        db[col_name].drop()

    if clean_customers:
        _insert_in_batches(db["customers"], clean_customers, cfg.batch_size)
    if clean_products:
        _insert_in_batches(db["products"], clean_products, cfg.batch_size)
    if valid_orders:
        _insert_in_batches(db["orders_clean"], valid_orders, cfg.batch_size)
    if rejected_orders:
        _insert_in_batches(db["rejected_orders"], rejected_orders, cfg.batch_size)

    _ensure_silver_indexes(db)

    return {
        "customers_clean": len(clean_customers),
        "products_clean": len(clean_products),
        "orders_clean": len(valid_orders),
        "orders_rejected": len(rejected_orders),
    }
