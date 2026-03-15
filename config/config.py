import os

KAFKA_BOOTSTRAP_SERVERS   = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_TRANSACTIONS  = "transactions"
KAFKA_TOPIC_FRAUD_ALERTS  = "fraud-alerts"
KAFKA_CONSUMER_GROUP      = "fraud-detection-group"

MODEL_PATH  = os.getenv("MODEL_PATH",  "model/fraud_model.pkl")
SCALER_PATH = os.getenv("SCALER_PATH", "model/scaler.pkl")
FEATURE_COLUMNS = [
    "amount", "hour_of_day", "day_of_week",
    "merchant_category_encoded", "transaction_velocity",
    "amount_zscore", "distance_from_home",
    "is_foreign", "is_online", "days_since_last_txn",
]
FRAUD_THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "0.5"))

DASHBOARD_HOST  = os.getenv("DASHBOARD_HOST", "0.0.0.0")
DASHBOARD_PORT  = int(os.getenv("DASHBOARD_PORT", "5000"))

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB   = int(os.getenv("REDIS_DB", "0"))
REDIS_MAX_ALERTS = 1000

TXN_RATE_PER_SECOND  = int(os.getenv("TXN_RATE_PER_SECOND", "10"))
FRAUD_INJECTION_RATE = float(os.getenv("FRAUD_INJECTION_RATE", "0.02"))
