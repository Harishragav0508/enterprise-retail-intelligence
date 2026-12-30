import csv
import io
import json
import os
import sqlite3
import subprocess
import sys
from datetime import datetime
from flask import Flask, Response, jsonify, render_template, request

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


def build_summary(kpis: dict, cities: list[dict]) -> dict:
    total_orders = int(kpis.get("silver_counts", {}).get("orders", 0) or 0)
    total_rev = float(kpis.get("total_order_amount", 0.0) or 0.0)
    failed = int(kpis.get("payment_status_breakdown", {}).get("FAILED", 0) or 0)
    low_stock = int(kpis.get("low_stock_alert_count", 0) or 0)
    avg_order_value = round(total_rev / total_orders, 2) if total_orders else 0.0
    failure_rate = round((failed / total_orders) * 100, 1) if total_orders else 0.0
    quality_score = max(70, min(99, round(100 - (failure_rate * 0.6) - (low_stock * 0.08))))
    top_risk = max(cities, key=lambda c: c["failure_rate"], default=None)
    return {
        "total_orders": total_orders,
        "total_rev": round(total_rev, 2),
        "failed": failed,
        "low_stock": low_stock,
        "avg_order_value": avg_order_value,
        "failure_rate": failure_rate,
        "quality_score": quality_score,
        "top_risk_city": top_risk,
        "last_updated": datetime.now().strftime("%b %d, %Y %I:%M %p"),
    }


@app.route("/")
def index():
    kpis = get_kpis()
    cities = get_city_metrics()
    summary = build_summary(kpis, cities)
    return render_template("index.html", kpis=kpis, cities=cities, summary=summary)


@app.route("/api/refresh", methods=["POST"])
def refresh_warehouse():
    etl_script = os.path.join(BASE_DIR, "etl_jobs", "transform_medallion.py")
    load_script = os.path.join(BASE_DIR, "warehouse", "load_gold.py")
    try:
        subprocess.run([sys.executable, etl_script], check=True)
        subprocess.run([sys.executable, load_script], check=True)
        kpis = get_kpis()
        cities = get_city_metrics()
        return jsonify({
            "status": "ok",
            "kpis": kpis,
            "cities": cities,
            "summary": build_summary(kpis, cities),
        })
    except subprocess.CalledProcessError as exc:
        return jsonify({"status": "error", "detail": str(exc)}), 500


@app.route("/api/export.csv")
def export_csv():
    cities = get_city_metrics()
    output = io.StringIO()
    writer = csv.writer(output)
    writer.writerow(["City", "Revenue (INR)", "Orders", "Failed Payments", "Failure Rate (%)"])
    for c in cities:
        writer.writerow([c["city"], c["revenue"], c["total_orders"], c["failed_payments"], c["failure_rate"]])
    return Response(
        output.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": "attachment; filename=retail_city_metrics.csv"},
    )


@app.route("/api/sql", methods=["POST"])
def run_sql():
    query = (request.get_json(silent=True) or {}).get("query", "").strip()
    if not query.lower().startswith("select"):
        return jsonify({"error": "Only read-only SELECT queries are allowed."}), 400
    if not os.path.exists(DB_PATH):
        return jsonify({"error": "SQLite warehouse not found."}), 404
    try:
        conn = sqlite3.connect(DB_PATH)
        conn.row_factory = sqlite3.Row
        cur = conn.execute(query)
        rows = [dict(r) for r in cur.fetchmany(50)]
        cols = [d[0] for d in cur.description] if cur.description else []
        conn.close()
        return jsonify({"columns": cols, "rows": rows})
    except sqlite3.Error as exc:
        return jsonify({"error": str(exc)}), 400


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5050))
    app.run(host="0.0.0.0", port=port, debug=False)