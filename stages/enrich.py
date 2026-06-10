from datetime import datetime, timedelta
from typing import List, Dict, Any


def enrich_data(cleaned_data: dict, config: dict) -> dict:
    """
    Executes Stage 3: Implements PEP Propagation and
    Rolling Transaction Velocity Analytics.
    """
    print("\n>>> [STAGE 3] Beginning Anti-Money Laundering Feature Enrichment...")

    txs = cleaned_data["transactions"]
    custs = cleaned_data["customers"]

    # Map customers by ID for fast O(1) profile lookups
    customer_lookup = {c["customer_id"]: c for c in custs}

    # Fetch thresholds dynamically from config.yaml
    max_tx_7d = config["velocity"]["thresholds"]["high_txn_count_7d"]
    max_val_30d = config["velocity"]["thresholds"]["high_total_value_30d"]

    enriched_transactions: List[dict] = []

    # Sort transactions chronologically by date to accurately compute historical rolling windows
    sorted_txs = sorted(txs, key=lambda x: x["transaction_date"])

    for i, current_tx in enumerate(sorted_txs):
        cust_id = current_tx["customer_id"]
        current_date = datetime.strptime(current_tx["transaction_date"], "%Y-%m-%d")

        # ---------------------------------------------------------
        # ENRICHMENT A: PEP Propagation
        # ---------------------------------------------------------
        cust_profile = customer_lookup.get(cust_id)
        is_pep = cust_profile["pep_flag"] if cust_profile else False
        current_tx["is_pep_transaction"] = is_pep

        # ---------------------------------------------------------
        # ENRICHMENT B: Rolling Velocity Engine (Pure Python Windowing)
        # ---------------------------------------------------------
        txn_count_7d = 0
        total_val_30d = 0.0

        # Scan backwards through previous transactions to build rolling metrics
        for j in range(i, -1, -1):
            historical_tx = sorted_txs[j]

            # Only evaluate historical rows belonging to the same customer
            if historical_tx["customer_id"] != cust_id:
                continue

            hist_date = datetime.strptime(historical_tx["transaction_date"], "%Y-%m-%d")
            days_difference = (current_date - hist_date).days

            # Strict lower boundary check: historical dates cannot be in the future during processing loops
            if days_difference < 0:
                continue

            # Within 7-day rolling window
            if days_difference <= 7:
                txn_count_7d += 1

            # Within 30-day rolling window
            if days_difference <= 30:
                total_val_30d += historical_tx["amount_gbp"]

        # Append computed window aggregations directly to the record payload
        current_tx["txn_count_7d"] = txn_count_7d
        current_tx["total_val_30d"] = round(total_val_30d, 2)

        # Evaluate risk conditions against config thresholds
        if txn_count_7d > max_tx_7d or total_val_30d > max_val_30d:
            current_tx["velocity_risk_band"] = "High"
        else:
            current_tx["velocity_risk_band"] = "Low"

        enriched_transactions.append(current_tx)

    print(f"[SUCCESS] Stage 3 Processing Metrics:")
    print(f" -> Enriched Transaction Records: {len(enriched_transactions)}")

    # Calculate how many transactions flagged as High Risk
    high_risk_count = sum(1 for t in enriched_transactions if t["velocity_risk_band"] == "High")
    print(f" -> High Velocity Risk Flagged Rows: {high_risk_count}")

    return {
        "transactions": enriched_transactions,
        "customers": custs
    }