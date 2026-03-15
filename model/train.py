import os, json, pickle
import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import classification_report, confusion_matrix, roc_auc_score, average_precision_score
import xgboost as xgb

FEATURE_COLUMNS = [
    "amount", "hour_of_day", "day_of_week",
    "merchant_category_encoded", "transaction_velocity",
    "amount_zscore", "distance_from_home",
    "is_foreign", "is_online", "days_since_last_txn",
]

def main():
    os.makedirs("model", exist_ok=True)

    print("[1/5] Loading dataset...")
    df = pd.read_csv("data/transactions.csv")
    X = df[FEATURE_COLUMNS]
    y = df["is_fraud"]
    print(f"      Samples: {len(X):,} | Fraud rate: {y.mean():.2%}")

    print("[2/5] Splitting...")
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, stratify=y, random_state=42
    )

    print("[3/5] Scaling features...")
    scaler = StandardScaler()
    X_train_sc = scaler.fit_transform(X_train)
    X_test_sc  = scaler.transform(X_test)

    pos_weight = (y_train == 0).sum() / (y_train == 1).sum()
    print(f"      scale_pos_weight = {pos_weight:.1f}")

    print("[4/5] Training XGBoost...")
    model = xgb.XGBClassifier(
        n_estimators=400,
        max_depth=6,
        learning_rate=0.05,
        subsample=0.8,
        colsample_bytree=0.8,
        scale_pos_weight=pos_weight,
        eval_metric="aucpr",
        early_stopping_rounds=30,
        random_state=42,
        n_jobs=-1,
    )
    model.fit(
        X_train_sc, y_train,
        eval_set=[(X_test_sc, y_test)],
        verbose=50,
    )

    print("[5/5] Evaluating...")
    y_prob = model.predict_proba(X_test_sc)[:, 1]
    y_pred = (y_prob >= 0.5).astype(int)
    roc = roc_auc_score(y_test, y_prob)
    ap  = average_precision_score(y_test, y_prob)

    print("\n" + "="*50)
    print(classification_report(y_test, y_pred, target_names=["Legit", "Fraud"]))
    print(f"  ROC-AUC           : {roc:.4f}")
    print(f"  Average Precision : {ap:.4f}")
    print("="*50)

    with open("model/fraud_model.pkl", "wb")  as f: pickle.dump(model,  f)
    with open("model/scaler.pkl",      "wb")  as f: pickle.dump(scaler, f)

    with open("model/metrics.json", "w") as f:
        json.dump({"roc_auc": round(roc,4), "average_precision": round(ap,4)}, f, indent=2)

    print("\nModel saved → model/fraud_model.pkl")
    print("Scaler saved → model/scaler.pkl")
    print("Training complete!")

if __name__ == "__main__":
    main()
