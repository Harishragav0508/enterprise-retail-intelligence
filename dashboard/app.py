import json
import os
import sqlite3
import subprocess
import sys
from flask import Flask, jsonify, render_template

BASE_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
GOLD_KPIS_PATH = os.path.join(BASE_DIR, "data", "gold", "kpis.json")
DB_PATH = os.path.join(BASE_DIR, "data", "warehouse", "retail.db")

app = Flask(__name__)


def get_kpis() -> dict:
    if not os.path.exists(GOLD_KPIS_PATH):
        return {
            "total_order_amount": 0.0,
            "silver_counts": {"orders": 0, "payments": 0, "inventory": 0},
            "payment_status_breakdown": {},
            "low_stock_alert_count": 0,
        }
    with open(GOLD_KPIS_PATH, "r", encoding="utf-8") as fh:
        return json.load(fh)


def get_city_metrics() -> list[dict]:
    if not os.path.exists(DB_PATH):
        return []
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    rows = conn.execute(
        """
        SELECT
            g.city,
            g.revenue,
            COUNT(o.order_id) AS total_orders,
            SUM(CASE WHEN UPPER(p.payment_status) = 'FAILED' THEN 1 ELSE 0 END) AS failed_payments
        FROM gold_city_revenue g
        LEFT JOIN silver_orders o ON o.city = g.city
        LEFT JOIN silver_payments p ON p.order_id = o.order_id
        GROUP BY g.city, g.revenue
        ORDER BY g.revenue DESC
        """
    ).fetchall()
    conn.close()

    result = []
    for r in rows:
        total = r["total_orders"] or 0
        failed = r["failed_payments"] or 0
        rate = round((failed / total) * 100, 1) if total else 0.0
        result.append(
            {
                "city": r["city"],
                "revenue": round(float(r["revenue"] or 0.0), 2),
                "total_orders": total,
                "failed_payments": failed,
                "failure_rate": rate,
            }
        )
    return result


@app.route("/")
def index():
    return render_template("index.html", kpis=get_kpis(), cities=get_city_metrics())


@app.route("/api/refresh", methods=["POST"])
def refresh_warehouse():
    etl_script = os.path.join(BASE_DIR, "etl_jobs", "transform_medallion.py")
    load_script = os.path.join(BASE_DIR, "warehouse", "load_gold.py")
    try:
        subprocess.run([sys.executable, etl_script], check=True)
        subprocess.run([sys.executable, load_script], check=True)
        return jsonify({"status": "ok", "kpis": get_kpis(), "cities": get_city_metrics()})
    except subprocess.CalledProcessError as exc:
        return jsonify({"status": "error", "detail": str(exc)}), 500


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5050, debug=True)
    