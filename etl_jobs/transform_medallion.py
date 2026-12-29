import json
import os
from collections import defaultdict
from datetime import datetime, timezone

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BRONZE_DIR = os.path.join(BASE_DIR, "data", "bronze")
SILVER_DIR = os.path.join(BASE_DIR, "data", "silver")
GOLD_DIR = os.path.join(BASE_DIR, "data", "gold")


def load_bronze_records(topic: str) -> list[dict]:
    topic_dir = os.path.join(BRONZE_DIR, topic)
    if not os.path.exists(topic_dir):
        return []

    seen_keys = set()
    cleaned = []

    for fname in sorted(os.listdir(topic_dir)):
        if not fname.endswith(".jsonl"):
            continue
        fpath = os.path.join(topic_dir, fname)
        with open(fpath, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                row = json.loads(line)
                dedup_key = (row.get("topic", topic), row.get("partition"), row.get("offset"))
                if dedup_key in seen_keys:
                    continue
                seen_keys.add(dedup_key)

                payload = row.get("payload")
                if not isinstance(payload, dict):
                    continue

                record = dict(payload)
                record["_topic"] = row.get("topic", topic)
                record["_offset"] = row.get("offset")
                record["_ingested_at"] = row.get("ingested_at")
                cleaned.append(record)

    return cleaned


def write_jsonl(path: str, rows: list[dict]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r) + "\n")


def main() -> None:
    orders = load_bronze_records("retail_orders")
    payments = load_bronze_records("retail_payments")
    inventory = load_bronze_records("retail_inventory")

    write_jsonl(os.path.join(SILVER_DIR, "orders.jsonl"), orders)
    write_jsonl(os.path.join(SILVER_DIR, "payments.jsonl"), payments)
    write_jsonl(os.path.join(SILVER_DIR, "inventory.jsonl"), inventory)

    # Gold aggregations
    total_order_amount = 0.0
    city_revenue = defaultdict(float)
    for o in orders:
        amt = float(o.get("total_amount") or o.get("amount") or 0.0)
        total_order_amount += amt
        city = o.get("city") or o.get("warehouse_city") or "UNKNOWN"
        city_revenue[city] += amt

    payment_counts = defaultdict(int)
    for p in payments:
        status = str(p.get("payment_status") or p.get("status") or "UNKNOWN").upper()
        payment_counts[status] += 1

    low_stock_events = []
    for inv in inventory:
        stock = inv.get("stock_remaining")
        if isinstance(stock, (int, float)) and stock <= 15:
            low_stock_events.append(inv)

    os.makedirs(GOLD_DIR, exist_ok=True)
    kpis = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "silver_counts": {
            "orders": len(orders),
            "payments": len(payments),
            "inventory": len(inventory),
        },
        "total_order_amount": round(total_order_amount, 2),
        "payment_status_breakdown": dict(payment_counts),
        "low_stock_alert_count": len(low_stock_events),
    }

    with open(os.path.join(GOLD_DIR, "kpis.json"), "w", encoding="utf-8") as fh:
        json.dump(kpis, fh, indent=2)

    city_rows = [
        {"city": c, "revenue": round(rev, 2)}
        for c, rev in sorted(city_revenue.items(), key=lambda x: x[1], reverse=True)
    ]
    write_jsonl(os.path.join(GOLD_DIR, "city_revenue.jsonl"), city_rows)

    print("Silver & Gold ETL complete.")
    print(json.dumps(kpis, indent=2))


if __name__ == "__main__":
    main()