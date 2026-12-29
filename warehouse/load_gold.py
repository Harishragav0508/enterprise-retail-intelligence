import json
import os
import sqlite3

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SILVER_DIR = os.path.join(BASE_DIR, "data", "silver")
GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")
DB_PATH = os.path.join(BASE_DIR, "data", "warehouse", "retail.db")


def read_jsonl(path: str) -> list[dict]:
    if not os.path.exists(path):
        return []
    rows = []
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def main() -> None:
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    cur = conn.cursor()

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_orders (
            order_id TEXT PRIMARY KEY,
            customer_id TEXT,
            city TEXT,
            product_id TEXT,
            category TEXT,
            total_amount REAL,
            order_status TEXT,
            event_time TEXT,
            ingested_at TEXT
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS silver_payments (
            payment_id TEXT PRIMARY KEY,
            order_id TEXT,
            amount REAL,
            payment_method TEXT,
            payment_status TEXT,
            event_time TEXT,
            ingested_at TEXT
        )
        """
    )

    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS gold_city_revenue (
            city TEXT PRIMARY KEY,
            revenue REAL
        )
        """
    )

    orders = read_jsonl(os.path.join(SILVER_DIR, "orders.jsonl"))
    for idx, o in enumerate(orders):
        oid = str(o.get("order_id") or f"ord_{idx}")
        cur.execute(
            """
            INSERT OR REPLACE INTO silver_orders
            (order_id, customer_id, city, product_id, category, total_amount, order_status, event_time, ingested_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                oid,
                o.get("customer_id"),
                o.get("city") or o.get("warehouse_city") or "UNKNOWN",
                o.get("product_id"),
                o.get("category"),
                float(o.get("total_amount") or o.get("amount") or 0.0),
                o.get("order_status") or o.get("status"),
                o.get("event_time"),
                o.get("_ingested_at"),
            ),
        )

    payments = read_jsonl(os.path.join(SILVER_DIR, "payments.jsonl"))
    for idx, p in enumerate(payments):
        pid = str(p.get("payment_id") or f"pay_{idx}")
        cur.execute(
            """
            INSERT OR REPLACE INTO silver_payments
            (payment_id, order_id, amount, payment_method, payment_status, event_time, ingested_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pid,
                p.get("order_id"),
                float(p.get("amount") or p.get("total_amount") or 0.0),
                p.get("payment_method"),
                str(p.get("payment_status") or p.get("status") or "UNKNOWN").upper(),
                p.get("event_time"),
                p.get("_ingested_at"),
            ),
        )

    city_rows = read_jsonl(os.path.join(GOLD_DIR, "city_revenue.jsonl"))
    for c in city_rows:
        cur.execute(
            """
            INSERT OR REPLACE INTO gold_city_revenue (city, revenue)
            VALUES (?, ?)
            """,
            (c.get("city"), float(c.get("revenue") or 0.0)),
        )

    conn.commit()

    top_cities = cur.execute(
        "SELECT city, revenue FROM gold_city_revenue ORDER BY revenue DESC LIMIT 5"
    ).fetchall()
    order_cnt = cur.execute("SELECT COUNT(*) FROM silver_orders").fetchone()[0]
    pay_cnt = cur.execute("SELECT COUNT(*) FROM silver_payments").fetchone()[0]
    conn.close()

    print(f"Loaded SQLite warehouse -> orders={order_cnt}, payments={pay_cnt}")
    print("Top cities by revenue:", top_cities)


if __name__ == "__main__":
    main()