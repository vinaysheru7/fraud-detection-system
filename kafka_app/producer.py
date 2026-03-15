import json, time, uuid, random, logging, sys, os
from datetime import datetime
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kafka import KafkaProducer
from config.config import (
    KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC_TRANSACTIONS,
    TXN_RATE_PER_SECOND, FRAUD_INJECTION_RATE,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-8s %(message)s")
log = logging.getLogger(__name__)

MERCHANT_CATEGORIES = [
    "grocery", "gas_station", "restaurant", "online_retail",
    "travel", "entertainment", "healthcare", "education", "atm", "other",
]
CAT_MAP = {c: i for i, c in enumerate(MERCHANT_CATEGORIES)}

def make_transaction(fraud=False):
    now = datetime.utcnow()
    cat = random.choice(MERCHANT_CATEGORIES)
    if fraud:
        amount   = round(random.lognormvariate(5.5, 1.5), 2)
        hour     = random.choice([0, 1, 2, 3, 23])
        velocity = random.randint(8, 25)
        zscore   = random.gauss(3.0, 1.5)
        distance = random.uniform(200, 5000)
        foreign  = int(random.random() < 0.60)
        online   = int(random.random() < 0.70)
        gap      = random.expovariate(5)
    else:
        amount   = round(random.lognormvariate(3.5, 1.2), 2)
        hour     = now.hour
        velocity = random.randint(0, 4)
        zscore   = random.gauss(0, 1)
        distance = random.expovariate(0.1)
        foreign  = int(random.random() < 0.05)
        online   = int(random.random() < 0.30)
        gap      = random.expovariate(0.5)

    return {
        "transaction_id":            str(uuid.uuid4()),
        "user_id":                   f"USR-{random.randint(1000, 9999)}",
        "timestamp":                 now.isoformat() + "Z",
        "amount":                    amount,
        "currency":                  "USD",
        "merchant_name":             f"Merchant_{random.randint(1, 200)}",
        "merchant_category":         cat,
        "hour_of_day":               hour,
        "day_of_week":               now.weekday(),
        "merchant_category_encoded": CAT_MAP[cat],
        "transaction_velocity":      velocity,
        "amount_zscore":             round(zscore, 4),
        "distance_from_home":        round(distance, 2),
        "is_foreign":                foreign,
        "is_online":                 online,
        "days_since_last_txn":       round(gap, 4),
    }

def run():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    log.info("Producer started | topic=%s rate=%d/s fraud=%.1f%%",
             KAFKA_TOPIC_TRANSACTIONS, TXN_RATE_PER_SECOND, FRAUD_INJECTION_RATE * 100)

    sent     = 0
    interval = 1.0 / TXN_RATE_PER_SECOND

    try:
        while True:
            fraud = random.random() < FRAUD_INJECTION_RATE
            txn   = make_transaction(fraud=fraud)
            producer.send(KAFKA_TOPIC_TRANSACTIONS, key=txn["user_id"].encode(), value=txn)
            sent += 1
            if sent % 100 == 0:
                log.info("Sent %d transactions", sent)
            time.sleep(interval)
    except KeyboardInterrupt:
        log.info("Stopping producer...")
    finally:
        producer.flush()
        producer.close()
        log.info("Producer closed. Total sent: %d", sent)

if __name__ == "__main__":
    run()
