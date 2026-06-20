"""
DAG: etl_oltp_to_olap
Deskripsi: Batch ETL dari PostgreSQL (OLTP) ke ClickHouse (OLAP)
Jadwal: Setiap jam (incremental) + harian (full mart refresh)
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from textwrap import dedent

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago

# ── Dependencies: install di Airflow container ──────────────────────────────
# pip install psycopg2-binary clickhouse-driver pandas

log = logging.getLogger(__name__)

# ── DAG Config ──────────────────────────────────────────────────────────────
default_args = {
    "owner": "data-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

dag = DAG(
    dag_id="etl_oltp_to_olap",
    description="Incremental ETL dari PostgreSQL OLTP ke ClickHouse OLAP",
    default_args=default_args,
    schedule_interval="0 * * * *",   # setiap jam
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["etl", "oltp", "olap", "ecommerce"],
    doc_md=dedent("""
        ## ETL: OLTP → OLAP Pipeline

        Pipeline ini mengekstrak data incremental dari PostgreSQL,
        mentransformasinya ke star schema, lalu memuatnya ke ClickHouse.

        ### Flow:
        ```
        PostgreSQL (OLTP)
          ├── customers  ──► dim_customer
          ├── products   ──► dim_product
          ├── categories ──► dim_category
          ├── orders     ──► fact_orders
          ├── order_items──► fact_order_items
          └── payments   ──► (enrichment di fact_orders)
                               │
                               ▼
                         ClickHouse Marts
                           ├── mart_daily_sales
                           ├── mart_customer_rfm
                           └── mart_product_performance
        ```
    """),
)

# ── Connection Helpers ───────────────────────────────────────────────────────

def get_pg_conn():
    """Koneksi ke PostgreSQL OLTP."""
    import psycopg2
    return psycopg2.connect(
        host="postgres",
        port=5432,
        dbname="oltp_db",
        user="oltp_user",
        password="oltp_pass123",
    )


def get_ch_client():
    """Koneksi ke ClickHouse OLAP."""
    from clickhouse_driver import Client
    return Client(
        host="clickhouse",
        port=9000,
        database="olap_db",
        user="olap_user",
        password="olap_pass123",
    )


# ── Task Functions ───────────────────────────────────────────────────────────

def extract_and_load_dimensions(**context):
    """Load semua dimension tables (full refresh - kecil, aman)."""
    import pandas as pd

    pg = get_pg_conn()
    ch = get_ch_client()

    # --- dim_customer ---
    log.info("Loading dim_customer...")
    df_cust = pd.read_sql("""
        SELECT
            customer_id::TEXT,
            full_name,
            email,
            COALESCE(city, 'Unknown')     AS city,
            COALESCE(province, 'Unknown') AS province,
            created_at,
            updated_at
        FROM customers
        ORDER BY updated_at
    """, pg)

    if not df_cust.empty:
        ch.execute("INSERT INTO dim_customer VALUES", df_cust.to_dict("records"))
        log.info(f"dim_customer: {len(df_cust)} rows loaded")

    # --- dim_product ---
    log.info("Loading dim_product...")
    df_prod = pd.read_sql("""
        SELECT
            p.product_id::TEXT,
            p.sku,
            p.name,
            p.category_id,
            COALESCE(c.name, 'Uncategorized') AS category_name,
            p.price,
            COALESCE(p.cost_price, 0)         AS cost_price,
            p.is_active::INT,
            p.updated_at
        FROM products p
        LEFT JOIN categories c USING(category_id)
    """, pg)

    if not df_prod.empty:
        ch.execute("INSERT INTO dim_product VALUES", df_prod.to_dict("records"))
        log.info(f"dim_product: {len(df_prod)} rows loaded")

    # --- dim_category ---
    log.info("Loading dim_category...")
    df_cat = pd.read_sql("""
        SELECT
            c.category_id,
            c.name,
            c.parent_id,
            p.name AS parent_name
        FROM categories c
        LEFT JOIN categories p ON p.category_id = c.parent_id
    """, pg)

    if not df_cat.empty:
        ch.execute("INSERT INTO dim_category VALUES", df_cat.to_dict("records"))
        log.info(f"dim_category: {len(df_cat)} rows loaded")

    pg.close()
    log.info("Dimension tables loaded successfully.")


def extract_and_load_fact_orders(**context):
    """Load fact_orders secara incremental (berdasarkan updated_at)."""
    import pandas as pd
    from datetime import datetime, timedelta

    pg = get_pg_conn()
    ch = get_ch_client()

    # Watermark: ambil data yang diupdate dalam 2 jam terakhir
    watermark = datetime.utcnow() - timedelta(hours=2)
    log.info(f"Extracting orders updated since: {watermark}")

    df = pd.read_sql("""
        SELECT
            o.order_id::TEXT,
            TO_CHAR(o.ordered_at, 'YYYYMMDD')::INT         AS order_date_key,
            o.customer_id::TEXT,
            COALESCE(o.payment_method, 'unknown')           AS payment_method,
            o.status,
            o.payment_status,
            COALESCE(o.shipping_city, 'Unknown')            AS shipping_city,
            COALESCE(o.shipping_cost, 0)                    AS shipping_cost,
            COALESCE(o.subtotal, 0)                         AS subtotal,
            COALESCE(o.discount, 0)                         AS discount,
            COALESCE(o.total_amount, 0)                     AS total_amount,
            COUNT(oi.item_id)                               AS item_count,
            o.ordered_at,
            o.paid_at,
            o.shipped_at,
            o.delivered_at
        FROM orders o
        LEFT JOIN order_items oi USING(order_id)
        WHERE o.updated_at >= %(watermark)s
        GROUP BY o.order_id, o.customer_id, o.payment_method, o.status,
                 o.payment_status, o.shipping_city, o.shipping_cost,
                 o.subtotal, o.discount, o.total_amount, o.ordered_at,
                 o.paid_at, o.shipped_at, o.delivered_at
        ORDER BY o.ordered_at
    """, pg, params={"watermark": watermark})

    if not df.empty:
        # Convert nullable datetimes
        for col in ["paid_at", "shipped_at", "delivered_at"]:
            df[col] = df[col].where(df[col].notna(), other=None)

        ch.execute("INSERT INTO fact_orders VALUES", df.to_dict("records"))
        log.info(f"fact_orders: {len(df)} rows upserted")
    else:
        log.info("fact_orders: no new data")

    pg.close()


def extract_and_load_fact_order_items(**context):
    """Load fact_order_items secara incremental."""
    import pandas as pd
    from datetime import datetime, timedelta

    pg = get_pg_conn()
    ch = get_ch_client()

    watermark = datetime.utcnow() - timedelta(hours=2)

    df = pd.read_sql("""
        SELECT
            oi.item_id::TEXT,
            oi.order_id::TEXT,
            TO_CHAR(o.ordered_at, 'YYYYMMDD')::INT         AS order_date_key,
            o.customer_id::TEXT,
            oi.product_id::TEXT,
            COALESCE(p.category_id, 0)                     AS category_id,
            oi.quantity,
            oi.unit_price,
            COALESCE(p.cost_price, 0)                      AS cost_price,
            oi.subtotal,
            oi.subtotal - (COALESCE(p.cost_price,0) * oi.quantity) AS gross_profit,
            o.ordered_at
        FROM order_items oi
        JOIN orders o USING(order_id)
        LEFT JOIN products p USING(product_id)
        WHERE o.updated_at >= %(watermark)s
        ORDER BY o.ordered_at, oi.item_id
    """, pg, params={"watermark": watermark})

    if not df.empty:
        ch.execute("INSERT INTO fact_order_items VALUES", df.to_dict("records"))
        log.info(f"fact_order_items: {len(df)} rows loaded")
    else:
        log.info("fact_order_items: no new data")

    pg.close()


def refresh_mart_daily_sales(**context):
    """Refresh mart_daily_sales untuk 7 hari terakhir."""
    ch = get_ch_client()

    log.info("Refreshing mart_daily_sales...")
    ch.execute("""
        INSERT INTO mart_daily_sales
        SELECT
            toDate(fi.ordered_at)                               AS sale_date,
            toInt32(formatDateTime(fi.ordered_at, '%Y%m%d'))    AS date_key,
            fi.category_id,
            dp.category_name,
            dc.province,
            count(DISTINCT fi.order_id)                         AS order_count,
            sum(fi.quantity)                                    AS item_count,
            sum(fi.subtotal)                                    AS total_revenue,
            sum(fi.cost_price * fi.quantity)                    AS total_cost,
            sum(fi.gross_profit)                                AS gross_profit,
            avg(fo.total_amount)                                AS avg_order_value
        FROM fact_order_items fi
        JOIN dim_product dp USING(product_id)
        JOIN fact_orders fo ON fo.order_id = fi.order_id
                JOIN dim_customer dc ON dc.customer_id = fo.customer_id
        WHERE fi.ordered_at >= today() - 7
          AND fo.status = 'delivered'
        GROUP BY sale_date, date_key, fi.category_id, dp.category_name, dc.province
    """)
    log.info("mart_daily_sales refreshed.")


def refresh_mart_customer_rfm(**context):
    """Hitung segmentasi RFM customer."""
    ch = get_ch_client()

    log.info("Refreshing mart_customer_rfm...")
    ch.execute("""
        INSERT INTO mart_customer_rfm
        SELECT
            dc.customer_id,
            dc.full_name,
            dc.city,
            dc.province,
            min(toDate(fo.ordered_at))                          AS first_order_date,
            max(toDate(fo.ordered_at))                          AS last_order_date,
            dateDiff('day', max(toDate(fo.ordered_at)), today()) AS recency_days,
            count(DISTINCT fo.order_id)                         AS frequency,
            sum(fo.total_amount)                                AS monetary,
            avg(fo.total_amount)                                AS avg_order_value,
            multiIf(
                dateDiff('day', max(toDate(fo.ordered_at)), today()) <= 30
                    AND count(DISTINCT fo.order_id) >= 5, 'Champions',
                dateDiff('day', max(toDate(fo.ordered_at)), today()) <= 60
                    AND count(DISTINCT fo.order_id) >= 3, 'Loyal',
                dateDiff('day', max(toDate(fo.ordered_at)), today()) <= 90, 'At Risk',
                'Lost'
            )                                                   AS rfm_segment,
            today()                                             AS snapshot_date
        FROM dim_customer dc
        JOIN fact_orders fo ON fo.customer_id = dc.customer_id
        WHERE fo.status NOT IN ('cancelled', 'refunded')
        GROUP BY dc.customer_id, dc.full_name, dc.city, dc.province
    """)
    log.info("mart_customer_rfm refreshed.")


def refresh_mart_product_performance(**context):
    """Hitung product performance untuk 30 hari terakhir."""
    ch = get_ch_client()

    log.info("Refreshing mart_product_performance...")
    ch.execute("""
        INSERT INTO mart_product_performance
        SELECT
            dp.product_id,
            dp.sku,
            dp.name                                             AS product_name,
            dp.category_name,
            sum(fi.quantity)                                    AS total_sold_qty,
            sum(fi.subtotal)                                    AS total_revenue,
            sum(fi.cost_price * fi.quantity)                    AS total_cost,
            sum(fi.gross_profit)                                AS gross_profit,
            round(sum(fi.gross_profit) / nullIf(sum(fi.subtotal),0) * 100, 2) AS profit_margin_pct,
            count(DISTINCT fi.order_id)                         AS order_count,
            today() - 30                                        AS period_start,
            today()                                             AS period_end
        FROM fact_order_items fi
        JOIN dim_product dp USING(product_id)
        WHERE fi.ordered_at >= today() - 30
        GROUP BY dp.product_id, dp.sku, dp.name, dp.category_name
        ORDER BY total_revenue DESC
    """)
    log.info("mart_product_performance refreshed.")


# ── Task Definition ──────────────────────────────────────────────────────────

start = EmptyOperator(task_id="start", dag=dag)
end   = EmptyOperator(task_id="end",   dag=dag)

t_dims = PythonOperator(
    task_id="load_dimensions",
    python_callable=extract_and_load_dimensions,
    dag=dag,
)

t_fact_orders = PythonOperator(
    task_id="load_fact_orders",
    python_callable=extract_and_load_fact_orders,
    dag=dag,
)

t_fact_items = PythonOperator(
    task_id="load_fact_order_items",
    python_callable=extract_and_load_fact_order_items,
    dag=dag,
)

t_mart_sales = PythonOperator(
    task_id="refresh_mart_daily_sales",
    python_callable=refresh_mart_daily_sales,
    dag=dag,
)

t_mart_rfm = PythonOperator(
    task_id="refresh_mart_customer_rfm",
    python_callable=refresh_mart_customer_rfm,
    dag=dag,
)

t_mart_product = PythonOperator(
    task_id="refresh_mart_product_performance",
    python_callable=refresh_mart_product_performance,
    dag=dag,
)

# ── Task Dependencies ────────────────────────────────────────────────────────
#
# start
#   └── load_dimensions
#         └── load_fact_orders ──────────────────────┐
#         └── load_fact_order_items ─────────────────┤
#                                                     ▼
#                                          refresh_mart_daily_sales
#                                          refresh_mart_customer_rfm
#                                          refresh_mart_product_performance
#                                                     └── end

start >> t_dims
t_dims >> [t_fact_orders, t_fact_items]
[t_fact_orders, t_fact_items] >> [t_mart_sales, t_mart_rfm, t_mart_product]
[t_mart_sales, t_mart_rfm, t_mart_product] >> end
