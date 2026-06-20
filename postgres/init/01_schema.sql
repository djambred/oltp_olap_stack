-- ============================================================
-- OLTP Database Schema (PostgreSQL)
-- Contoh: E-Commerce Transactional Database
-- ============================================================

-- Enable extensions
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Buat replication user untuk Debezium CDC
CREATE USER debezium_user REPLICATION LOGIN PASSWORD 'debezium_pass123';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium_user;

-- ============================================================
-- MASTER TABLES
-- ============================================================

CREATE TABLE customers (
    customer_id     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    full_name       VARCHAR(150) NOT NULL,
    email           VARCHAR(150) UNIQUE NOT NULL,
    phone           VARCHAR(20),
    city            VARCHAR(100),
    province        VARCHAR(100),
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE categories (
    category_id     SERIAL PRIMARY KEY,
    name            VARCHAR(100) NOT NULL,
    parent_id       INT REFERENCES categories(category_id),
    created_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE products (
    product_id      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    sku             VARCHAR(50) UNIQUE NOT NULL,
    name            VARCHAR(255) NOT NULL,
    category_id     INT REFERENCES categories(category_id),
    price           NUMERIC(15,2) NOT NULL,
    cost_price      NUMERIC(15,2),
    stock_qty       INT DEFAULT 0,
    is_active       BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- ============================================================
-- TRANSACTIONAL TABLES
-- ============================================================

CREATE TABLE orders (
    order_id        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    customer_id     UUID NOT NULL REFERENCES customers(customer_id),
    status          VARCHAR(30) NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending','confirmed','shipped','delivered','cancelled','refunded')),
    payment_method  VARCHAR(30) CHECK (payment_method IN ('transfer','credit_card','e-wallet','cod')),
    payment_status  VARCHAR(20) DEFAULT 'unpaid' CHECK (payment_status IN ('unpaid','paid','refunded')),
    shipping_city   VARCHAR(100),
    shipping_cost   NUMERIC(12,2) DEFAULT 0,
    subtotal        NUMERIC(15,2) NOT NULL DEFAULT 0,
    discount        NUMERIC(15,2) DEFAULT 0,
    total_amount    NUMERIC(15,2) NOT NULL DEFAULT 0,
    ordered_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    paid_at         TIMESTAMP WITH TIME ZONE,
    shipped_at      TIMESTAMP WITH TIME ZONE,
    delivered_at    TIMESTAMP WITH TIME ZONE,
    updated_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE order_items (
    item_id         UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id        UUID NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_id      UUID NOT NULL REFERENCES products(product_id),
    quantity        INT NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(15,2) NOT NULL,
    subtotal        NUMERIC(15,2) GENERATED ALWAYS AS (quantity * unit_price) STORED
);

CREATE TABLE stock_movements (
    movement_id     UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    product_id      UUID NOT NULL REFERENCES products(product_id),
    movement_type   VARCHAR(20) NOT NULL CHECK (movement_type IN ('in','out','adjustment')),
    quantity        INT NOT NULL,
    reference_id    UUID,   -- bisa order_id atau purchase_id
    notes           TEXT,
    moved_at        TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE payments (
    payment_id      UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    order_id        UUID NOT NULL REFERENCES orders(order_id),
    amount          NUMERIC(15,2) NOT NULL,
    method          VARCHAR(30),
    gateway_ref     VARCHAR(100),
    status          VARCHAR(20) DEFAULT 'pending',
    paid_at         TIMESTAMP WITH TIME ZONE,
    created_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- ============================================================
-- INDEXES untuk performa OLTP
-- ============================================================

CREATE INDEX idx_orders_customer ON orders(customer_id);
CREATE INDEX idx_orders_status ON orders(status);
CREATE INDEX idx_orders_ordered_at ON orders(ordered_at DESC);
CREATE INDEX idx_order_items_order ON order_items(order_id);
CREATE INDEX idx_order_items_product ON order_items(product_id);
CREATE INDEX idx_stock_movements_product ON stock_movements(product_id);
CREATE INDEX idx_products_category ON products(category_id);
CREATE INDEX idx_payments_order ON payments(order_id);

-- ============================================================
-- TRIGGERS: auto update updated_at
-- ============================================================

CREATE OR REPLACE FUNCTION update_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customers_updated BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

CREATE TRIGGER trg_products_updated BEFORE UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

CREATE TRIGGER trg_orders_updated BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION update_updated_at();

-- ============================================================
-- PUBLICATION untuk Debezium CDC
-- ============================================================

CREATE PUBLICATION debezium_pub FOR TABLE
    customers, products, categories, orders, order_items, payments, stock_movements;

-- ============================================================
-- SAMPLE DATA
-- ============================================================

-- Categories
INSERT INTO categories (name) VALUES
    ('Elektronik'),('Fashion'),('Makanan & Minuman'),
    ('Kesehatan'),('Olahraga'),('Rumah Tangga');

INSERT INTO categories (name, parent_id) VALUES
    ('Smartphone', 1),('Laptop', 1),('Headphone', 1),
    ('Baju Pria', 2),('Baju Wanita', 2),('Sepatu', 2),
    ('Suplemen', 4),('Alat Gym', 5);

-- Customers
INSERT INTO customers (full_name, email, phone, city, province) VALUES
    ('Budi Santoso',    'budi.santoso@email.com',    '08111222333', 'Jakarta Selatan', 'DKI Jakarta'),
    ('Siti Rahayu',     'siti.rahayu@email.com',     '08122333444', 'Bandung',         'Jawa Barat'),
    ('Ahmad Fauzi',     'ahmad.fauzi@email.com',     '08133444555', 'Surabaya',        'Jawa Timur'),
    ('Dewi Lestari',    'dewi.lestari@email.com',    '08144555666', 'Medan',           'Sumatera Utara'),
    ('Reza Pratama',    'reza.pratama@email.com',    '08155666777', 'Yogyakarta',      'DI Yogyakarta'),
    ('Nur Hidayah',     'nur.hidayah@email.com',     '08166777888', 'Semarang',        'Jawa Tengah'),
    ('Hendra Wijaya',   'hendra.wijaya@email.com',   '08177888999', 'Makassar',        'Sulawesi Selatan'),
    ('Rina Kusuma',     'rina.kusuma@email.com',     '08188999000', 'Denpasar',        'Bali'),
    ('Eko Purnomo',     'eko.purnomo@email.com',     '08199000111', 'Palembang',       'Sumatera Selatan'),
    ('Yuni Astuti',     'yuni.astuti@email.com',     '08100111222', 'Balikpapan',      'Kalimantan Timur');

-- Products
INSERT INTO products (sku, name, category_id, price, cost_price, stock_qty) VALUES
    ('SKU-001', 'iPhone 15 Pro 256GB',        7,  18999000, 15000000, 50),
    ('SKU-002', 'Samsung Galaxy S24 256GB',   7,  14999000, 11000000, 75),
    ('SKU-003', 'MacBook Air M2 8GB',         8,  19500000, 16000000, 30),
    ('SKU-004', 'Lenovo ThinkPad X1 Carbon',  8,  22000000, 18000000, 25),
    ('SKU-005', 'Sony WH-1000XM5',            9,   5500000,  3800000, 100),
    ('SKU-006', 'Baju Kemeja Pria Slim',      10,    199000,    80000, 200),
    ('SKU-007', 'Dress Wanita Batik Modern',  11,    350000,   120000, 150),
    ('SKU-008', 'Sepatu Running Nike Air',    12,   1299000,   750000, 80),
    ('SKU-009', 'Whey Protein 2kg',           13,    650000,   350000, 120),
    ('SKU-010', 'Dumbbell Set 20kg',          14,    899000,   500000, 60);

-- Orders + Items (banyak variasi status dan waktu)
DO $$
DECLARE
    v_customer_ids UUID[];
    v_product_ids  UUID[];
    v_cust_id      UUID;
    v_prod_id      UUID;
    v_order_id     UUID;
    v_statuses     TEXT[] := ARRAY['delivered','delivered','delivered','shipped','confirmed','cancelled'];
    v_payments     TEXT[] := ARRAY['transfer','credit_card','e-wallet','cod'];
    i              INT;
    j              INT;
    v_qty          INT;
    v_price        NUMERIC;
    v_days_ago     INT;
BEGIN
    SELECT ARRAY(SELECT customer_id FROM customers) INTO v_customer_ids;
    SELECT ARRAY(SELECT product_id FROM products)  INTO v_product_ids;

    FOR i IN 1..50 LOOP
        v_cust_id := v_customer_ids[1 + floor(random() * array_length(v_customer_ids, 1))::INT];
        v_days_ago := floor(random() * 90)::INT;  -- random dalam 90 hari terakhir

        INSERT INTO orders (
            customer_id, status, payment_method, payment_status,
            shipping_city, shipping_cost, subtotal, total_amount, ordered_at
        )
        VALUES (
            v_cust_id,
            v_statuses[1 + floor(random() * 6)::INT],
            v_payments[1 + floor(random() * 4)::INT],
            CASE WHEN v_statuses[1 + floor(random() * 6)::INT] = 'cancelled' THEN 'unpaid' ELSE 'paid' END,
            'Jakarta',
            25000,
            0,
            0,
            NOW() - (v_days_ago || ' days')::INTERVAL
        )
        RETURNING order_id INTO v_order_id;

        -- Tambahkan 1-3 item per order
        FOR j IN 1..(1 + floor(random() * 3)::INT) LOOP
            v_prod_id := v_product_ids[1 + floor(random() * array_length(v_product_ids, 1))::INT];
            v_qty     := 1 + floor(random() * 3)::INT;
            SELECT price INTO v_price FROM products WHERE product_id = v_prod_id;

            INSERT INTO order_items (order_id, product_id, quantity, unit_price)
            VALUES (v_order_id, v_prod_id, v_qty, v_price)
            ON CONFLICT DO NOTHING;
        END LOOP;

        -- Update subtotal & total
        UPDATE orders SET
            subtotal     = (SELECT COALESCE(SUM(subtotal),0) FROM order_items WHERE order_id = v_order_id),
            total_amount = (SELECT COALESCE(SUM(subtotal),0) FROM order_items WHERE order_id = v_order_id) + 25000
        WHERE order_id = v_order_id;
    END LOOP;
END $$;

-- Payments untuk orders yang paid
INSERT INTO payments (order_id, amount, method, gateway_ref, status, paid_at)
SELECT
    order_id,
    total_amount,
    payment_method,
    'REF-' || UPPER(SUBSTRING(order_id::TEXT, 1, 8)),
    'success',
    ordered_at + INTERVAL '1 hour'
FROM orders
WHERE payment_status = 'paid';

DO $$
BEGIN
    RAISE NOTICE 'OLTP schema dan sample data berhasil dibuat!';
END $$;
