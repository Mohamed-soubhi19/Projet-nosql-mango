// Exemples de requêtes MongoDB (mongosh) sur la base ecommerce_bigdata
// Exécution : docker exec -it bigdata-mongodb mongosh ecommerce_bigdata /path/to/mongosh_examples.js
// ou copier-coller dans mongosh.

// 1. Vérifier les index sur orders_clean
db.orders_clean.getIndexes();

// 2. Top 5 des clients VIP (couche Gold)
db.kpi_customer_rfm.find({ loyalty_tier: "VIP" }).sort({ monetary: -1 }).limit(5);

// 3. Analyser le plan d'exécution d'une requête indexée (explain)
db.orders_clean.find({ status: "completed", order_date: { $gte: "2026-12-01" } }).explain("executionStats");

// 4. Agrégation à la volée : CA par méthode de paiement
db.orders_clean.aggregate([
  { $match: { status: "completed" } },
  {
    $group: {
      _id: "$payment_method",
      total_revenue: { $sum: "$total_amount" },
      orders_count: { $sum: 1 },
      avg_basket: { $avg: "$total_amount" }
    }
  },
  { $sort: { total_revenue: -1 } }
]);

// 5. Inspecter les raisons de rejet qualité (couche Silver)
db.rejected_orders.aggregate([
  { $group: { _id: "$reason", count: { $sum: 1 } } },
  { $sort: { count: -1 } }
]);
