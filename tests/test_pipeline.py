"""Tests unitaires et d'intégration du pipeline Big Data NoSQL (MongoDB)."""

from collections import defaultdict
from copy import deepcopy
from pathlib import Path
import sys
import tempfile
import types
import unittest
from typing import Any


def _install_pymongo_stub_if_missing() -> None:
    """Fournit les symboles pymongo minimaux si pymongo n'est pas installé localement."""
    if "pymongo" in sys.modules:
        return
    try:
        import pymongo  # noqa: F401
        return
    except ImportError:
        pass

    pymongo_mod = types.ModuleType("pymongo")
    pymongo_mod.ASCENDING = 1
    pymongo_mod.DESCENDING = -1

    class _StubClient:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

    pymongo_mod.MongoClient = _StubClient

    db_mod = types.ModuleType("pymongo.database")
    db_mod.Database = object

    errors_mod = types.ModuleType("pymongo.errors")

    class _StubPyMongoError(Exception):
        pass

    errors_mod.PyMongoError = _StubPyMongoError

    sys.modules["pymongo"] = pymongo_mod
    sys.modules["pymongo.database"] = db_mod
    sys.modules["pymongo.errors"] = errors_mod


_install_pymongo_stub_if_missing()

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analytics_report import build_analytics_report  # noqa: E402
from src.bronze_ingest import run_bronze_ingestion  # noqa: E402
from src.config import PipelineConfig  # noqa: E402
from src.generate_data import run_generation  # noqa: E402
from src.gold_aggregate import run_gold_aggregations  # noqa: E402
from src.silver_transform import run_silver_transformation  # noqa: E402


def _get_nested(doc: dict[str, Any], dotted_key: str) -> Any:
    current: Any = doc
    for part in dotted_key.split("."):
        if not isinstance(current, dict) or part not in current:
            return None
        current = current[part]
    return current


def _eval_expr(doc: dict[str, Any], expr: Any) -> Any:
    if isinstance(expr, str):
        if expr.startswith("$"):
            return _get_nested(doc, expr[1:])
        return expr
    if isinstance(expr, dict):
        if "$round" in expr:
            val, digits = expr["$round"]
            return round(float(_eval_expr(doc, val)), int(digits))
        if "$size" in expr:
            seq = _eval_expr(doc, expr["$size"])
            return len(seq) if seq is not None else 0
        if "$gte" in expr:
            left, right = expr["$gte"]
            return _eval_expr(doc, left) >= _eval_expr(doc, right)
        if "$switch" in expr:
            for branch in expr["$switch"]["branches"]:
                if _eval_expr(doc, branch["case"]):
                    return _eval_expr(doc, branch["then"])
            return _eval_expr(doc, expr["$switch"]["default"])
        return {k: _eval_expr(doc, v) for k, v in expr.items()}
    return expr


class InMemoryCursor:
    """Curseur minimal compatible PyMongo pour les tests."""

    def __init__(self, docs: list[dict[str, Any]]) -> None:
        self._docs = docs

    def sort(self, key_or_list: str | list[tuple[str, int]], direction: int = 1) -> "InMemoryCursor":
        if isinstance(key_or_list, str):
            pairs = [(key_or_list, direction)]
        else:
            pairs = key_or_list
        for field, order in reversed(pairs):
            self._docs.sort(
                key=lambda d: (_get_nested(d, field) is None, _get_nested(d, field)),
                reverse=(order < 0),
            )
        return self

    def limit(self, count: int) -> "InMemoryCursor":
        self._docs = self._docs[:count]
        return self

    def __iter__(self):
        return iter(self._docs)


class InMemoryInsertResult:
    def __init__(self, count: int) -> None:
        self.inserted_ids = list(range(count))


class InMemoryCollection:
    """Collection MongoDB simulée en mémoire supportant CRUD et Aggregation Pipeline."""

    def __init__(self, db: "InMemoryDatabase", name: str) -> None:
        self._db = db
        self.name = name
        self.docs: list[dict[str, Any]] = []
        self.indexes: list[Any] = []

    def drop(self) -> None:
        self.docs.clear()
        self.indexes.clear()

    def insert_many(self, documents: list[dict[str, Any]], ordered: bool = True) -> InMemoryInsertResult:
        for doc in documents:
            copied = deepcopy(doc)
            copied.setdefault("_id", f"{self.name}_{len(self.docs) + 1}")
            self.docs.append(copied)
        return InMemoryInsertResult(len(documents))

    def create_index(self, keys: list[tuple[str, int]], unique: bool = False) -> None:
        self.indexes.append({"keys": keys, "unique": unique})

    def count_documents(self, query: dict[str, Any]) -> int:
        return len(list(self.find(query)))

    def find(
        self, query: dict[str, Any] | None = None, projection: dict[str, int] | None = None
    ) -> InMemoryCursor:
        query = query or {}
        matched = []
        for doc in self.docs:
            if all(_get_nested(doc, k) == v for k, v in query.items()):
                item = deepcopy(doc)
                if projection:
                    if projection.get("_id") == 0:
                        item.pop("_id", None)
                    for k, flag in projection.items():
                        if k != "_id" and flag == 0:
                            item.pop(k, None)
                matched.append(item)
        return InMemoryCursor(matched)

    def aggregate(self, pipeline: list[dict[str, Any]], allowDiskUse: bool = False) -> list[dict[str, Any]]:
        docs = deepcopy(self.docs)
        for stage in pipeline:
            if "$match" in stage:
                cond = stage["$match"]
                docs = [d for d in docs if all(_get_nested(d, k) == v for k, v in cond.items())]
            elif "$unwind" in stage:
                field = stage["$unwind"].lstrip("$")
                unwound: list[dict[str, Any]] = []
                for d in docs:
                    arr = _get_nested(d, field) or []
                    for elem in arr:
                        copy_doc = deepcopy(d)
                        copy_doc[field] = elem
                        unwound.append(copy_doc)
                docs = unwound
            elif "$group" in stage:
                spec = stage["$group"]
                id_expr = spec["_id"]
                groups: dict[Any, list[dict[str, Any]]] = defaultdict(list)
                raw_keys: dict[Any, Any] = {}
                for d in docs:
                    gval = _eval_expr(d, id_expr)
                    hash_key = (
                        tuple(sorted(gval.items())) if isinstance(gval, dict) else gval
                    )
                    groups[hash_key].append(d)
                    raw_keys[hash_key] = gval

                grouped_docs: list[dict[str, Any]] = []
                for hkey, bucket in groups.items():
                    out_doc: dict[str, Any] = {"_id": raw_keys[hkey]}
                    for out_field, acc in spec.items():
                        if out_field == "_id":
                            continue
                        if "$sum" in acc:
                            expr = acc["$sum"]
                            if expr == 1:
                                out_doc[out_field] = len(bucket)
                            else:
                                out_doc[out_field] = sum(float(_eval_expr(x, expr) or 0) for x in bucket)
                        elif "$avg" in acc:
                            vals = [float(_eval_expr(x, acc["$avg"]) or 0) for x in bucket]
                            out_doc[out_field] = sum(vals) / len(vals) if vals else 0.0
                        elif "$first" in acc:
                            out_doc[out_field] = _eval_expr(bucket[0], acc["$first"])
                        elif "$max" in acc:
                            out_doc[out_field] = max(_eval_expr(x, acc["$max"]) for x in bucket)
                        elif "$addToSet" in acc:
                            seen = []
                            for x in bucket:
                                val = _eval_expr(x, acc["$addToSet"])
                                if val not in seen:
                                    seen.append(val)
                            out_doc[out_field] = seen
                    grouped_docs.append(out_doc)
                docs = grouped_docs
            elif "$project" in stage:
                spec = stage["$project"]
                projected: list[dict[str, Any]] = []
                for d in docs:
                    out: dict[str, Any] = {}
                    if spec.get("_id", 1) != 0 and "_id" in d:
                        out["_id"] = d["_id"]
                    for field, rule in spec.items():
                        if field == "_id":
                            continue
                        if rule == 1:
                            out[field] = d.get(field)
                        else:
                            out[field] = _eval_expr(d, rule)
                    projected.append(out)
                docs = projected
            elif "$sort" in stage:
                for field, order in reversed(list(stage["$sort"].items())):
                    docs.sort(
                        key=lambda d: (_get_nested(d, field) is None, _get_nested(d, field)),
                        reverse=(order < 0),
                    )
            elif "$limit" in stage:
                docs = docs[: int(stage["$limit"])]
            elif "$out" in stage:
                target = self._db[stage["$out"]]
                target.drop()
                if docs:
                    target.insert_many(docs)
        return docs


class InMemoryDatabase:
    def __init__(self) -> None:
        self._collections: dict[str, InMemoryCollection] = {}

    def __getitem__(self, name: str) -> InMemoryCollection:
        if name not in self._collections:
            self._collections[name] = InMemoryCollection(self, name)
        return self._collections[name]


class TestBigDataNoSQLPipeline(unittest.TestCase):
    """Vérifie les couches Génération -> Bronze -> Silver -> Gold -> Rapport."""

    def test_end_to_end_pipeline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            raw_dir = tmp_path / "raw"
            out_dir = tmp_path / "output"

            cfg = PipelineConfig(
                num_customers=40,
                num_products=20,
                num_orders=300,
                batch_size=50,
                random_seed=42,
            )

            gen_stats = run_generation(cfg, output_dir=raw_dir)
            self.assertEqual(gen_stats["customers"], 40)
            self.assertEqual(gen_stats["products"], 20)
            self.assertEqual(gen_stats["orders"], 300)

            db = InMemoryDatabase()

            bronze_stats = run_bronze_ingestion(db, raw_dir=raw_dir, config=cfg)
            self.assertEqual(bronze_stats["raw_orders"], 300)
            self.assertIn("_bronze_meta", db["raw_orders"].docs[0])

            silver_stats = run_silver_transformation(db, config=cfg)
            self.assertEqual(
                silver_stats["orders_clean"] + silver_stats["orders_rejected"],
                300,
            )
            self.assertGreater(silver_stats["orders_clean"], 250)
            self.assertGreater(silver_stats["orders_rejected"], 0)
            self.assertGreaterEqual(len(db["orders_clean"].indexes), 4)

            sample_clean = db["orders_clean"].docs[0]
            self.assertIn("customer", sample_clean)
            self.assertIn("items", sample_clean)
            self.assertGreater(sample_clean["total_amount"], 0)

            gold_stats = run_gold_aggregations(db)
            self.assertGreater(gold_stats["kpi_daily_sales"], 0)
            self.assertGreater(gold_stats["kpi_category_performance"], 0)
            self.assertGreater(gold_stats["kpi_customer_rfm"], 0)
            self.assertGreater(gold_stats["kpi_city_sales"], 0)
            self.assertLessEqual(gold_stats["kpi_top_products"], 20)

            report = build_analytics_report(db, output_dir=out_dir)
            self.assertTrue((out_dir / "report.json").exists())
            self.assertGreater(report["summary"]["total_revenue"], 0)
            self.assertGreater(report["summary"]["completed_orders"], 0)
            self.assertTrue(len(report["categories"]) > 0)
            self.assertTrue(len(report["data_quality_rejections"]) > 0)


if __name__ == "__main__":
    unittest.main()
