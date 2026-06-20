-- ============================================================
-- OLAP Data Warehouse Schema (ClickHouse)
-- Star Schema untuk E-Commerce Analytics
-- ============================================================

-- Init script dijalankan terhadap database 'default',
-- jadi harus pindah ke olap_db secara eksplisit.
CREATE DATABASE IF NOT EXISTS olap_db;
USE olap_db;

-- ============================================================
-- DIMENSION TABLES
-- ============================================================

-- Dim: Waktu (Date Dimension)
CREATE TABLE IF NOT EXISTS dim_date (
    date_key        Int32,          -- YYYYMMDD
    full_date       Date,
    day_of_week     UInt8,          -- 1=Minggu, 7=Sabtu
    day_name        String,
    day_of_month    UInt8,
    day_of_year     UInt16,
    week_of_year    UInt8,
    month_number    UInt8,
    month_name      String,
    quarter         UInt8,
    year            UInt16,
    is_weekend      UInt8,
    is_holiday      UInt8 DEFAULT 0
) ENGINE = MergeTree()
ORDER BY date_key;

-- Populate dim_date untuk 5 tahun (2022-2026)
INSERT INTO dim_date
SELECT
    toInt32(formatDateTime(d, '%Y%m%d'))     AS date_key,
    d                                         AS full_date,
    toDayOfWeek(d)                           AS day_of_week,
    dateName('weekday', d)                   AS day_name,
    toDayOfMonth(d)                          AS day_of_month,
    toDayOfYear(d)                           AS day_of_year,
    toWeek(d)                                AS week_of_year,
    toMonth(d)                               AS month_number,
    dateName('month', d)                     AS month_name,
    toQuarter(d)                             AS quarter,
    toYear(d)                                AS year,
    if(toDayOfWeek(d) IN (6, 7), 1, 0)      AS is_weekend,
    0                                         AS is_holiday
FROM (
    SELECT arrayJoin(
        arrayMap(x -> toDate('2022-01-01') + x,
        range(toUInt32(dateDiff('day', toDate('2022-01-01'), toDate('2026-12-31')) + 1)))
    ) AS d
);

-- Dim: Customer
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id     String,
    full_name       String,
    email           String,
    city            String,
    province        String,
    -- SCD Type 1 (overwrite)
    created_at      DateTime,
    updated_at      DateTime,
    -- ETL metadata
    etl_loaded_at   DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY customer_id;

-- Dim: Product
CREATE TABLE IF NOT EXISTS dim_product (
    product_id      String,
    sku             String,
    name            String,
    category_id     Int32,
    category_name   String,
    price           Decimal(15,2),
    cost_price      Decimal(15,2),
    is_active       UInt8,
    updated_at      DateTime,
    etl_loaded_at   DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY product_id;

-- Dim: Category (denormalized)
CREATE TABLE IF NOT EXISTS dim_category (
    category_id     Int32,
    name            String,
    parent_id       Nullable(Int32),
    parent_name     Nullable(String),
    etl_loaded_at   DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(etl_loaded_at)
ORDER BY category_id;

-- Dim: Payment Method
CREATE TABLE IF NOT EXISTS dim_payment_method (
    method_id       UInt8,
    method_name     String,
    method_group    String   -- 'digital', 'bank', 'cash'
) ENGINE = TinyLog;

-- NOTE: dalam mode multiquery, data VALUES harus satu baris dengan query
INSERT INTO dim_payment_method VALUES (1, 'transfer', 'bank'), (2, 'credit_card', 'bank'), (3, 'e-wallet', 'digital'), (4, 'cod', 'cash');

-- ============================================================
-- FACT TABLES
-- ============================================================

-- Fact: Orders (grain = 1 baris per order)
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id            String,
    order_date_key      Int32,
    customer_id         String,
    payment_method      String,
    status              String,
    payment_status      String,
    shipping_city       String,
    -- Measures
    shipping_cost       Decimal(12,2),
    subtotal            Decimal(15,2),
    discount            Decimal(15,2),
    total_amount        Decimal(15,2),
    item_count          UInt16,   -- denormalized untuk performa
    -- Timestamps
    ordered_at          DateTime,
    paid_at             Nullable(DateTime),
    shipped_at          Nullable(DateTime),
    delivered_at        Nullable(DateTime),
    -- ETL
    etl_loaded_at       DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(etl_loaded_at)
PARTITION BY toYYYYMM(ordered_at)
ORDER BY (order_date_key, customer_id, order_id);

-- Fact: Order Items (grain = 1 baris per order item)
CREATE TABLE IF NOT EXISTS fact_order_items (
    item_id             String,
    order_id            String,
    order_date_key      Int32,
    customer_id         String,
    product_id          String,
    category_id         Int32,
    -- Measures
    quantity            UInt16,
    unit_price          Decimal(15,2),
    cost_price          Decimal(15,2),
    subtotal            Decimal(15,2),
    gross_profit        Decimal(15,2),  -- subtotal - (cost_price * quantity)
    -- ETL
    ordered_at          DateTime,
    etl_loaded_at       DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(etl_loaded_at)
PARTITION BY toYYYYMM(ordered_at)
ORDER BY (order_date_key, order_id, item_id);

-- Fact: Stock Movements
CREATE TABLE IF NOT EXISTS fact_stock_movements (
    movement_id         String,
    product_id          String,
    category_id         Int32,
    movement_type       String,
    quantity            Int32,
    reference_id        Nullable(String),
    moved_at            DateTime,
    moved_date_key      Int32,
    etl_loaded_at       DateTime DEFAULT now()
) ENGINE = MergeTree()
PARTITION BY toYYYYMM(moved_at)
ORDER BY (moved_date_key, product_id, movement_id);

-- ============================================================
-- AGGREGATE / MART TABLES (pre-computed)
-- ============================================================

-- Sales summary per hari per kategori
CREATE TABLE IF NOT EXISTS mart_daily_sales (
    sale_date       Date,
    date_key        Int32,
    category_id     Int32,
    category_name   String,
    province        String,
    -- Measures
    order_count     UInt32,
    item_count      UInt32,
    total_revenue   Decimal(18,2),
    total_cost      Decimal(18,2),
    gross_profit    Decimal(18,2),
    avg_order_value Decimal(15,2),
    -- ETL
    etl_loaded_at   DateTime DEFAULT now()
) ENGINE = SummingMergeTree((order_count, item_count, total_revenue, total_cost, gross_profit))
PARTITION BY toYYYYMM(sale_date)
ORDER BY (date_key, category_id, province);

-- Customer RFM Snapshot
CREATE TABLE IF NOT EXISTS mart_customer_rfm (
    customer_id         String,
    full_name           String,
    city                String,
    province            String,
    -- RFM Metrics
    first_order_date    Date,
    last_order_date     Date,
    recency_days        UInt16,   -- hari sejak order terakhir
    frequency           UInt16,   -- jumlah order
    monetary            Decimal(15,2),  -- total spending
    avg_order_value     Decimal(15,2),
    -- Segmentasi
    rfm_segment         String,   -- 'Champions','Loyal','At Risk','Lost'
    -- ETL
    snapshot_date       Date DEFAULT today(),
    etl_loaded_at       DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(snapshot_date)
ORDER BY customer_id;

-- Product Performance
CREATE TABLE IF NOT EXISTS mart_product_performance (
    product_id          String,
    sku                 String,
    product_name        String,
    category_name       String,
    -- Metrics (rolling 30 hari)
    total_sold_qty      UInt32,
    total_revenue       Decimal(15,2),
    total_cost          Decimal(15,2),
    gross_profit        Decimal(15,2),
    profit_margin_pct   Float32,
    order_count         UInt32,
    -- ETL
    period_start        Date,
    period_end          Date,
    etl_loaded_at       DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(etl_loaded_at)
ORDER BY (product_id, period_start);

-- ============================================================
-- MATERIALIZED VIEWS untuk real-time aggregation
-- ============================================================

-- Kafka consumer table (untuk CDC dari Debezium)
CREATE TABLE IF NOT EXISTS kafka_orders_raw (
    payload String
) ENGINE = Kafka
SETTINGS
    kafka_broker_list = 'kafka:9092',
    kafka_topic_list  = 'oltp_db.public.orders',
    kafka_group_name  = 'clickhouse-consumer',
    kafka_format      = 'JSONAsString',
    kafka_num_consumers = 1;

-- View untuk parse JSON dari Kafka
-- CATATAN: Debezium ExtractNewRecordState add.fields memberi prefix '__'
-- (field-nya __op, __ts_ms, dst), dan timestamp berformat ISO-8601
-- sehingga perlu parseDateTimeBestEffort.
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_kafka_orders_to_fact
TO fact_orders AS
SELECT
    JSONExtractString(payload, 'order_id')                 AS order_id,
    toInt32(formatDateTime(
        parseDateTimeBestEffort(JSONExtractString(payload, 'ordered_at')), '%Y%m%d'
    ))                                                      AS order_date_key,
    JSONExtractString(payload, 'customer_id')              AS customer_id,
    JSONExtractString(payload, 'payment_method')           AS payment_method,
    JSONExtractString(payload, 'status')                   AS status,
    JSONExtractString(payload, 'payment_status')           AS payment_status,
    JSONExtractString(payload, 'shipping_city')            AS shipping_city,
    toDecimal64(JSONExtractString(payload,'shipping_cost'), 2)  AS shipping_cost,
    toDecimal64(JSONExtractString(payload,'subtotal'), 2)       AS subtotal,
    toDecimal64(JSONExtractString(payload,'discount'), 2)       AS discount,
    toDecimal64(JSONExtractString(payload,'total_amount'), 2)   AS total_amount,
    0                                                       AS item_count,
    parseDateTimeBestEffort(JSONExtractString(payload, 'ordered_at')) AS ordered_at,
    now()                                                   AS etl_loaded_at
FROM kafka_orders_raw
WHERE JSONExtractString(payload, '__op') IN ('c', 'u', 'r')  -- create/update/snapshot
  AND JSONExtractString(payload, 'order_id') != '';

-- ============================================================
-- USEFUL QUERIES untuk Analytics
-- ============================================================

-- (Simpan sebagai referensi, tidak dieksekusi)
-- Revenue harian 30 hari terakhir:
-- SELECT toDate(ordered_at) as date, sum(total_amount) as revenue, count() as orders
-- FROM fact_orders WHERE ordered_at >= today() - 30 AND status = 'delivered'
-- GROUP BY date ORDER BY date;

-- Top 5 produk by revenue bulan ini:
-- SELECT p.name, sum(fi.subtotal) as revenue, sum(fi.quantity) as qty_sold
-- FROM fact_order_items fi JOIN dim_product p USING(product_id)
-- WHERE toYYYYMM(fi.ordered_at) = toYYYYMM(today())
-- GROUP BY p.name ORDER BY revenue DESC LIMIT 5;
