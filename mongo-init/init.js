// Script exécuté automatiquement au premier démarrage du conteneur MongoDB
db = db.getSiblingDB("ecommerce_bigdata");

const collections = [
  "raw_customers",
  "raw_products",
  "raw_orders",
  "customers",
  "products",
  "orders_clean",
  "rejected_orders",
  "kpi_daily_sales",
  "kpi_category_performance",
  "kpi_customer_rfm",
  "kpi_city_sales",
  "kpi_top_products"
];

collections.forEach((name) => {
  if (!db.getCollectionNames().includes(name)) {
    db.createCollection(name);
  }
});

print("Base ecommerce_bigdata initialisée avec succès.");
