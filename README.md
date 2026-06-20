# OLTP + OLAP Stack dengan Docker Compose

Implementasi lengkap arsitektur data modern yang menggabungkan **OLTP** (Online Transaction Processing) dan **OLAP** (Online Analytical Processing) dengan dua pendekatan pipeline:

1. **CDC Real-time** — Debezium + Kafka → ClickHouse (streaming)
2. **Batch ETL** — Apache Airflow → ClickHouse (terjadwal per jam)

---

## Arsitektur

```
┌─────────────────────────────────────────────────────────────┐
│                      OLTP LAYER                             │
│   ┌─────────────────────────────────────────────────────┐   │
│   │  PostgreSQL 16                                      │   │
│   │  - orders, order_items, customers                   │   │
│   │  - products, payments, stock_movements              │   │
│   │  - WAL logical replication enabled                  │   │
│   └───────────────────────┬─────────────────────────────┘   │
└───────────────────────────┼─────────────────────────────────┘
                            │
           ┌────────────────┴─────────────────┐
           │ CDC (Real-time)                  │ Batch ETL (Hourly)
           ▼                                  ▼
┌──────────────────────┐          ┌──────────────────────────┐
│  Debezium Connect    │          │  Apache Airflow           │
│  (Change Data Cap.)  │          │  DAG: etl_oltp_to_olap   │
└──────────┬───────────┘          └──────────────┬───────────┘
           │                                     │
           ▼                                     │
┌──────────────────────┐                         │
│  Apache Kafka        │                         │
│  Topics:             │                         │
│  - oltp_db.orders    │                         │
│  - oltp_db.customers │                         │
│  - oltp_db.products  │                         │
└──────────┬───────────┘                         │
           │                                     │
           └─────────────┬───────────────────────┘
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                      OLAP LAYER                             │
│   ┌─────────────────────────────────────────────────────┐   │
│   │  ClickHouse                                         │   │
│   │  Dimensions: dim_customer, dim_product, dim_date    │   │
│   │  Facts:      fact_orders, fact_order_items          │   │
│   │  Marts:      mart_daily_sales, mart_customer_rfm    │   │
│   │              mart_product_performance               │   │
│   └─────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────┐
│                      BI LAYER                               │
│   Metabase — Dashboard & Self-service Analytics             │
└─────────────────────────────────────────────────────────────┘
```

---

## Struktur Direktori

```
oltp-olap-stack/
├── docker-compose.yml
├── postgres/
│   └── init/
│       └── 01_schema.sql          # OLTP schema + sample data
├── clickhouse/
│   ├── config/
│   │   └── custom.xml             # ClickHouse tuning
│   └── init/
│       └── 01_warehouse.sql       # Star schema + Kafka consumer
├── kafka/
│   └── connect/
│       └── postgres-connector.json # Debezium connector config
├── airflow/
│   └── dags/
│       └── etl_oltp_to_olap.py    # Airflow DAG
└── README.md
```

---

## Quick Start

### 1. Prasyarat

```bash
# Docker Engine 24+ dan Docker Compose v2
docker --version
docker compose version

# Pastikan RAM minimal 8GB
```

### 2. Clone & Jalankan

```bash
git clone <repo-url>
cd oltp-olap-stack

# Jalankan semua service
docker compose up -d

# Cek status
docker compose ps
```

### 3. Tunggu Service Ready (~3-5 menit)

```bash
# Monitor logs
docker compose logs -f postgres
docker compose logs -f clickhouse
docker compose logs -f debezium
```

### 4. Jika Container Sulit Start (Mode Recovery Log)

Gunakan langkah ini agar semua container tetap start dan log mudah diambil:

```bash
# Recreate dengan config terbaru
docker compose down
docker compose up -d

# Lihat status lengkap (termasuk exited)
docker compose ps -a

# Tarik log service inti
docker compose logs --tail=200 postgres airflow-db airflow-init zookeeper kafka clickhouse debezium
```

Jika perlu debug satu service:

```bash
docker compose up -d <service_name>
docker compose logs -f <service_name>
```

---

## Akses Service

| Service            | URL                      | Username         | Password         |
|--------------------|--------------------------|------------------|------------------|
| PostgreSQL (OLTP)  | localhost:5433           | oltp_user        | oltp_pass123     |
| pgAdmin (OLTP UI)  | http://localhost:5050    | admin@local.dev  | admin123         |
| Kafka UI           | http://localhost:8080    | —                | —                |
| ClickHouse HTTP    | http://localhost:8123    | olap_user        | olap_pass123     |
| ClickHouse UI      | http://localhost:5521    | olap_user        | olap_pass123     |
| Airflow            | http://localhost:8081    | admin            | admin123         |
| Metabase           | http://localhost:3000    | (setup wizard)   | —                |

---

## Penggunaan

### Query OLTP (PostgreSQL)

```sql
-- Transaksi normal: insert order baru
BEGIN;
  INSERT INTO orders (customer_id, payment_method, shipping_city, total_amount)
  VALUES ('uuid-here', 'e-wallet', 'Jakarta', 150000)
  RETURNING order_id;

  INSERT INTO order_items (order_id, product_id, quantity, unit_price)
  VALUES ('order-uuid', 'prod-uuid', 2, 75000);
COMMIT;
```

### Query OLAP (ClickHouse)

```sql
-- Revenue 30 hari terakhir per provinsi
SELECT
    dc.province,
    count(DISTINCT fo.order_id) AS total_orders,
    sum(fo.total_amount)        AS total_revenue,
    avg(fo.total_amount)        AS avg_order_value
FROM fact_orders fo
JOIN dim_customer dc USING(customer_id)
WHERE fo.ordered_at >= today() - 30
  AND fo.status = 'delivered'
GROUP BY dc.province
ORDER BY total_revenue DESC;

-- Top produk bulan ini
SELECT
    dp.name,
    dp.category_name,
    sum(fi.quantity)   AS qty_sold,
    sum(fi.subtotal)   AS revenue,
    sum(fi.gross_profit) AS profit
FROM fact_order_items fi
JOIN dim_product dp USING(product_id)
WHERE toYYYYMM(fi.ordered_at) = toYYYYMM(today())
GROUP BY dp.name, dp.category_name
ORDER BY revenue DESC
LIMIT 10;

-- Segmentasi RFM customer
SELECT rfm_segment, count() AS customer_count, sum(monetary) AS total_ltv
FROM mart_customer_rfm
GROUP BY rfm_segment
ORDER BY total_ltv DESC;
```

### Cek Status CDC (Debezium)

```bash
# List connector yang aktif
curl http://localhost:8083/connectors

# Status connector
curl http://localhost:8083/connectors/postgres-oltp-connector/status | jq .

# List Kafka topics
docker exec cdc_kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Trigger ETL Manual (Airflow)

```bash
# Via CLI
docker exec etl_airflow_scheduler airflow dags trigger etl_oltp_to_olap

# Atau lewat UI: http://localhost:8081
```

---

## Perbedaan OLTP vs OLAP

| Aspek              | OLTP (PostgreSQL)          | OLAP (ClickHouse)          |
|--------------------|----------------------------|----------------------------|
| **Tujuan**         | Transaksi harian           | Analitik & reporting       |
| **Query type**     | INSERT/UPDATE/DELETE        | SELECT aggregasi            |
| **Granularitas**   | Baris tunggal              | Jutaan baris sekaligus     |
| **Normalisasi**    | 3NF (highly normalized)    | Star/snowflake schema      |
| **Response time**  | Milliseconds               | Seconds (data besar)       |
| **Index**          | B-tree per kolom           | MergeTree + partition      |
| **Concurrency**    | Ribuan transaksi/detik     | Sedikit query besar        |
| **Data size**      | GB                         | TB – PB                    |

---

## Dua Pipeline: CDC vs Batch ETL

### CDC (Change Data Capture) — Real-time
- **Latency**: < 1 detik
- **Mekanisme**: Baca WAL (Write-Ahead Log) PostgreSQL
- **Cocok untuk**: Dashboard real-time, alert, monitoring
- **Tool**: Debezium → Kafka → ClickHouse Kafka Engine

### Batch ETL — Terjadwal
- **Latency**: Per jam (atau sesuai jadwal)
- **Mekanisme**: Watermark-based incremental extract
- **Cocok untuk**: Mart aggregation, laporan harian
- **Tool**: Airflow → psycopg2 → clickhouse-driver

---

## Troubleshooting

```bash
# PostgreSQL tidak mau start
docker compose logs postgres

# Debezium gagal connect
curl http://localhost:8083/connectors/postgres-oltp-connector/status
# Cek slot replication di PostgreSQL:
# SELECT * FROM pg_replication_slots;

# ClickHouse tidak menerima insert
docker exec olap_clickhouse clickhouse-client \
  --user olap_user --password olap_pass123 \
  --query "SELECT * FROM system.errors LIMIT 20"

# Reset semua (HATI-HATI: hapus semua data)
docker compose down -v
docker compose up -d
```

---

## Pengembangan Lanjutan

- [ ] Tambah **dbt** untuk transformasi SQL yang lebih terstruktur
- [ ] Tambah **Great Expectations** untuk data quality checks
- [ ] Integrasi **Grafana** untuk monitoring pipeline
- [ ] Implementasi **SCD Type 2** di dimension tables
- [ ] Tambah **Redis** untuk caching query results
- [ ] Setup **MinIO** sebagai data lake (raw zone)
