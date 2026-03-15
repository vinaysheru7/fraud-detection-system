import json, time, os, logging
from datetime import datetime, timedelta
from flask import Flask, render_template, jsonify, Response, stream_with_context
import redis

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)

def get_redis():
    r = redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)
    r.ping()
    return r

def get_metrics():
    try:
        r = get_redis()
        total  = int(r.get("metrics:total_transactions") or 0)
        fraud  = int(r.get("metrics:fraud_count")        or 0)
        rsum   = float(r.get("metrics:risk_score_sum")   or 0.0)
        avg_rs = round(rsum / total, 4) if total else 0.0
        raw    = r.lrange("alerts:recent", 0, 49)
        alerts = []
        for a in raw:
            try:
                alerts.append(json.loads(a))
            except Exception:
                pass
        return {
            "total_transactions": total,
            "fraud_count":        fraud,
            "fraud_rate_pct":     round(fraud / total * 100, 3) if total else 0.0,
            "avg_risk_score":     avg_rs,
            "alerts":             alerts,
            "updated_at":         datetime.utcnow().isoformat() + "Z",
            "source":             "redis",
        }
    except Exception as e:
        logging.warning("Redis error: %s", e)
        return demo_metrics()

def demo_metrics():
    import random
    merchants = ["QuickMart Online", "GlobePay", "NightShop", "FastCash ATM", "TravelEasy"]
    total = random.randint(55000, 65000)
    fraud = random.randint(950, 1150)
    return {
        "total_transactions": total,
        "fraud_count":        fraud,
        "fraud_rate_pct":     round(fraud / total * 100, 3),
        "avg_risk_score":     round(random.uniform(0.09, 0.14), 4),
        "alerts": [{
            "transaction_id": f"TXN-DEMO-{1000+i}",
            "user_id":        f"USR-{5000+i}",
            "amount":         round(random.uniform(150, 5000), 2),
            "timestamp":      (datetime.utcnow() - timedelta(seconds=i*25)).isoformat()+"Z",
            "risk_score":     round(random.uniform(0.65, 0.99), 4),
            "merchant_name":  random.choice(merchants),
            "is_foreign":     random.randint(0, 1),
            "is_online":      random.randint(0, 1),
        } for i in range(12)],
        "updated_at": datetime.utcnow().isoformat() + "Z",
        "source": "demo",
    }

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/api/metrics")
def metrics():
    return jsonify(get_metrics())

@app.route("/api/stream")
def stream():
    def generate():
        while True:
            yield f"data: {json.dumps(get_metrics())}\n\n"
            time.sleep(2)
    return Response(
        stream_with_context(generate()),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )

@app.route("/api/health")
def health():
    try:
        r = get_redis()
        total = r.get("metrics:total_transactions")
        fraud = r.get("metrics:fraud_count")
        return jsonify({"status": "ok", "redis": "connected",
                        "total": total, "fraud": fraud})
    except Exception as e:
        return jsonify({"status": "ok", "redis": f"error: {e}"})

if __name__ == "__main__":
    port = int(os.getenv("DASHBOARD_PORT", "5000"))
    app.run(host="0.0.0.0", port=port, debug=False)
