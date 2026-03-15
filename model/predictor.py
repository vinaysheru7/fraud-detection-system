import os, pickle, sys
import pandas as pd
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from config.config import MODEL_PATH, SCALER_PATH, FEATURE_COLUMNS, FRAUD_THRESHOLD

class FraudPredictor:
    def __init__(self):
        with open(MODEL_PATH,  "rb") as f: self.model  = pickle.load(f)
        with open(SCALER_PATH, "rb") as f: self.scaler = pickle.load(f)

    def predict(self, transaction: dict) -> dict:
        features   = pd.DataFrame([{col: transaction.get(col, 0) for col in FEATURE_COLUMNS}])
        X_scaled   = self.scaler.transform(features)
        risk_score = float(self.model.predict_proba(X_scaled)[0][1])
        return {
            "risk_score": round(risk_score, 4),
            "is_fraud":   risk_score >= FRAUD_THRESHOLD,
        }
