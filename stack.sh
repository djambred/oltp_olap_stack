#!/bin/bash
# ============================================================
# Helper Script: OLTP-OLAP Stack Management
# Usage: ./stack.sh [command]
# ============================================================

set -e

COMPOSE="docker compose"
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
RED='\033[0;31m'
NC='\033[0m'

print_ok()   { echo -e "${GREEN}[OK]${NC} $1"; }
print_warn() { echo -e "${YELLOW}[WARN]${NC} $1"; }
print_err()  { echo -e "${RED}[ERROR]${NC} $1"; }

# ── Commands ─────────────────────────────────────────────────

start() {
    echo "Starting OLTP+OLAP stack..."
    $COMPOSE up -d
    echo ""
    echo "Waiting for core services to be healthy (Debezium bisa butuh ±5 menit saat boot pertama)..."
    for i in $(seq 1 60); do
        UNHEALTHY=$(docker ps --filter "health=starting" --filter "health=unhealthy" --format '{{.Names}}' | grep -c -E 'oltp_|olap_clickhouse$|cdc_|etl_airflow_db' || true)
        if [ "$UNHEALTHY" -eq 0 ]; then
            break
        fi
        printf "  ...%d service(s) belum healthy, tunggu 10s\n" "$UNHEALTHY"
        sleep 10
    done
    status
}

stop() {
    $COMPOSE down
    print_ok "Stack stopped."
}

reset() {
    print_warn "This will DELETE all data! Press Ctrl+C to cancel..."
    sleep 5
    $COMPOSE down -v
    print_ok "Stack reset. Run './stack.sh start' to restart."
}

status() {
    echo ""
    echo "═══════════════════════════════════════"
    echo "         SERVICE STATUS"
    echo "═══════════════════════════════════════"
    $COMPOSE ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"
    echo ""
    echo "═══════════════════════════════════════"
    echo "         ACCESS URLS"
    echo "═══════════════════════════════════════"
    echo "  pgAdmin:       http://localhost:5050  (admin@local.dev / admin123)"
    echo "  Kafka UI:      http://localhost:8080"
    echo "  ClickHouse UI: http://localhost:5521  (olap_user / olap_pass123)"
    echo "  Airflow:       http://localhost:8081  (admin / admin123)"
    echo "  Metabase:      http://localhost:3000"
    echo ""
}

test_oltp() {
    echo "Testing OLTP (PostgreSQL)..."
    docker exec oltp_postgres psql -U oltp_user -d oltp_db -c "
        SELECT
            'customers' AS tabel, count(*) FROM customers
        UNION ALL SELECT 'products', count(*) FROM products
        UNION ALL SELECT 'orders',   count(*) FROM orders
        UNION ALL SELECT 'order_items', count(*) FROM order_items
        UNION ALL SELECT 'payments', count(*) FROM payments;
    "
    print_ok "OLTP test passed."
}

test_olap() {
    echo "Testing OLAP (ClickHouse)..."
    docker exec olap_clickhouse clickhouse-client \
        --user olap_user --password olap_pass123 \
        --database olap_db \
        --query "
            SELECT 'dim_date' AS tabel, count() FROM dim_date
            UNION ALL SELECT 'dim_customer', count() FROM dim_customer
            UNION ALL SELECT 'dim_product',  count() FROM dim_product
            UNION ALL SELECT 'fact_orders',  count() FROM fact_orders
            UNION ALL SELECT 'fact_order_items', count() FROM fact_order_items;
        "
    print_ok "OLAP test passed."
}

test_cdc() {
    echo "Testing CDC (Debezium connectors)..."
    RESPONSE=$(curl -s http://localhost:8083/connectors)
    echo "Active connectors: $RESPONSE"

    STATUS=$(curl -s http://localhost:8083/connectors/postgres-oltp-connector/status 2>/dev/null || echo "not found")
    echo "Connector status: $STATUS"
}

trigger_etl() {
    echo "Triggering Airflow ETL DAG..."
    docker exec etl_airflow_scheduler \
        airflow dags trigger etl_oltp_to_olap
    print_ok "DAG triggered. Check http://localhost:8081"
}

simulate_transactions() {
    echo "Simulating 10 new OLTP transactions..."
    docker exec oltp_postgres psql -U oltp_user -d oltp_db -c "
        DO \$\$
        DECLARE
            v_cust UUID;
            v_prod UUID;
            v_order UUID;
        BEGIN
            FOR i IN 1..10 LOOP
                SELECT customer_id INTO v_cust FROM customers ORDER BY random() LIMIT 1;
                SELECT product_id  INTO v_prod FROM products  ORDER BY random() LIMIT 1;

                INSERT INTO orders (customer_id, status, payment_method, payment_status,
                    shipping_city, shipping_cost, subtotal, total_amount)
                VALUES (v_cust, 'confirmed', 'e-wallet', 'paid', 'Jakarta', 15000, 100000, 115000)
                RETURNING order_id INTO v_order;

                INSERT INTO order_items (order_id, product_id, quantity, unit_price)
                VALUES (v_order, v_prod, 1, 100000);

                UPDATE orders SET
                    subtotal = 100000, total_amount = 115000
                WHERE order_id = v_order;
            END LOOP;
            RAISE NOTICE '10 transactions inserted!';
        END \$\$;
    "
    print_ok "Transactions inserted. CDC akan sync ke ClickHouse dalam ±10 detik (Kafka engine flush interval)."
}

logs() {
    SERVICE=${2:-""}
    if [ -z "$SERVICE" ]; then
        $COMPOSE logs -f --tail=50
    else
        $COMPOSE logs -f --tail=100 "$SERVICE"
    fi
}

help() {
    echo ""
    echo "Usage: ./stack.sh <command>"
    echo ""
    echo "Commands:"
    echo "  start               - Start all services"
    echo "  stop                - Stop all services"
    echo "  reset               - Stop and remove all volumes (DELETES DATA)"
    echo "  status              - Show service status and URLs"
    echo "  test-oltp           - Test PostgreSQL data"
    echo "  test-olap           - Test ClickHouse data"
    echo "  test-cdc            - Test Debezium CDC status"
    echo "  trigger-etl         - Manually trigger Airflow DAG"
    echo "  simulate            - Insert 10 sample transactions"
    echo "  logs [service]      - Follow logs (optional: service name)"
    echo ""
    echo "Examples:"
    echo "  ./stack.sh start"
    echo "  ./stack.sh simulate && ./stack.sh test-olap"
    echo "  ./stack.sh logs clickhouse"
    echo ""
}

# ── Entrypoint ───────────────────────────────────────────────
case "${1:-help}" in
    start)              start ;;
    stop)               stop ;;
    reset)              reset ;;
    status)             status ;;
    test-oltp)          test_oltp ;;
    test-olap)          test_olap ;;
    test-cdc)           test_cdc ;;
    trigger-etl)        trigger_etl ;;
    simulate)           simulate_transactions ;;
    logs)               logs "$@" ;;
    *)                  help ;;
esac
