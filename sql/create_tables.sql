CREATE TABLE IF NOT EXISTS orders (
    order_id    INT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    order_date  DATE NOT NULL,
    amount      NUMERIC(10,2) NOT NULL,
    status      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS daily_order_summary (
    summary_date     DATE PRIMARY KEY,
    order_count      INT NOT NULL,
    delivered_amount NUMERIC(12,2) NOT NULL,
    rejected_rows    INT NOT NULL
);
