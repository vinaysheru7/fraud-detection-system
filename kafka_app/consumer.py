import json, logging, sys, os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kafka import KafkaConsumer, KafkaProducer
import redis

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS  = "localhost:9092"
KAFKA_TOPIC_TRANSACTIONS = "transactions"
KAFKA_TOPIC_FRAUD_ALERTS = "fraud-alerts"
KAFKA_CONSUMER_GROUP     = "fraud-detection-group"

def get_redis():
    try:
        r = redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)
        r.ping()
        log.info("Redis connected ✓")
        return r
    except Exception:
        log.warning("Redis not available — metrics won't show on dashboard")
        return None

def run():
    from model.predictor import FraudPredictor
    predictor = FraudPredictor()
    log.info("Model loaded ✓")

    consumer = KafkaConsumer(
        KAFKA_TOPIC_TRANSACTIONS,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_CONSUMER_GROUP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="latest",
    )
    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, acks=1)
    r = get_redis()

    log.info("Listening on '%s'...", KAFKA_TOPIC_TRANSACTIONS)
    processed = fraud_count = 0

    for msg in consumer:
        txn        = msg.value
        prediction = predictor.predict(txn)
        processed += 1

        # ── Write metrics to Redis so dashboard can read them ──
        if r:
            pipe = r.pipeline()
            pipe.incr("metrics:total_transactions")
            pipe.incrbyfloat("metrics:risk_score_sum", prediction["risk_score"])

            if prediction["is_fraud"]:
                pipe.incr("metrics:fraud_count")
                alert = json.dumps({
                    "transaction_id": txn["transaction_id"],
                    "user_id":        txn["user_id"],
                    "amount":         txn["amount"],
                    "risk_score":     prediction["risk_score"],
                    "timestamp":      txn["timestamp"],
                    "merchant_name":  txn.get("merchant_name", "Unknown"),
                    "is_foreign":     txn.get("is_foreign", 0),
                    "is_online":      txn.get("is_online", 0),
                })
                pipe.lpush("alerts:recent", alert)
                pipe.ltrim("alerts:recent", 0, 999)
            pipe.execute()

        if prediction["is_fraud"]:
            fraud_count += 1
            log.warning("FRAUD txn=%s user=%s amount=%.2f score=%.3f",
                        txn["transaction_id"], txn["user_id"],
                        txn["amount"], prediction["risk_score"])

        if processed % 500 == 0:
            log.info("Processed %d | Fraud: %d (%.2f%%)",
                     processed, fraud_count, fraud_count/processed*100)

if __name__ == "__main__":
    run()
