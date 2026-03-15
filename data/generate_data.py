import numpy as np
import pandas as pd
from datetime import datetime, timedelta
import random, string, os

MERCHANT_CATEGORIES = [
    "grocery", "gas_station", "restaurant", "online_retail",
    "travel", "entertainment", "healthcare", "education", "atm", "other",
]
CAT_MAP = {c: i for i, c in enumerate(MERCHANT_CATEGORIES)}

def random_transaction_id():
    return "TXN-" + "".join(random.choices(string.ascii_uppercase + string.digits, k=10))

def generate_dataset(n_legit=50000, n_fraud=1000, seed=42):
    rng = np.random.default_rng(seed)
    records = []

    for _ in range(n_legit):
        ts = datetime.now() - timedelta(days=int(rng.integers(0, 90)))
        amount = float(rng.lognormal(mean=3.5, sigma=1.2))
        cat = str(rng.choice(MERCHANT_CATEGORIES))
        records.append({
            "transaction_id": random_transaction_id(),
            "timestamp": ts.isoformat(),
            "amount": round(amount, 2),
            "hour_of_day": ts.hour,
            "day_of_week": ts.weekday(),
            "merchant_category": cat,
            "merchant_category_encoded": CAT_MAP[cat],
            "transaction_velocity": int(rng.integers(0, 5)),
            "amount_zscore": float(rng.normal(0, 1)),
            "distance_from_home": float(rng.exponential(10)),
            "is_foreign": int(rng.random() < 0.05),
            "is_online": int(rng.random() < 0.30),
            "days_since_last_txn": float(rng.exponential(2)),
            "is_fraud": 0,
        })

    for _ in range(n_fraud):
        ts = datetime.now() - timedelta(days=int(rng.integers(0, 90)))
        amount = float(rng.lognormal(mean=5.5, sigma=1.5))
        cat = str(rng.choice(MERCHANT_CATEGORIES))
        records.append({
            "transaction_id": random_transaction_id(),
            "timestamp": ts.isoformat(),
            "amount": round(amount, 2),
            "hour_of_day": int(rng.choice([0, 1, 2, 3, 23])),
            "day_of_week": ts.weekday(),
            "merchant_category": cat,
            "merchant_category_encoded": CAT_MAP[cat],
            "transaction_velocity": int(rng.integers(8, 25)),
            "amount_zscore": float(rng.normal(3, 1.5)),
            "distance_from_home": float(rng.uniform(200, 5000)),
            "is_foreign": int(rng.random() < 0.60),
            "is_online": int(rng.random() < 0.70),
            "days_since_last_txn": float(rng.exponential(0.2)),
            "is_fraud": 1,
        })

    df = pd.DataFrame(records).sample(frac=1, random_state=seed).reset_index(drop=True)
    return df

if __name__ == "__main__":
    os.makedirs("data", exist_ok=True)
    df = generate_dataset()
    out = "data/transactions.csv"
    df.to_csv(out, index=False)
    print(f"Generated {len(df):,} transactions → {out}")
    print(df["is_fraud"].value_counts().to_string())
