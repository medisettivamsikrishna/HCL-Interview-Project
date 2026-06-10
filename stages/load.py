import csv
from typing import Dict, Any, List


def load_to_bigquery(enriched_data: dict, config: dict) -> None:
    """
    Executes Stage 4: Simulates a production BigQuery target load.
    Applies constraints from Section 4.4:
    - Creates a Star Schema (dim_customer, fact_transactions)
    - Emulates Fact Table clustering
    - Implements Date Partitioning on the high-risk activity data mart
    """
    print("\n>>> [STAGE 4] Initializing BigQuery Data Warehousing Stage...")

    txs = enriched_data["transactions"]
    custs = enriched_data["customers"]

    dataset_name = config["bigquery"]["dataset"]
    tables = config["bigquery"]["tables"]

    print(f"[INFO] Targeting BigQuery Dataset: '{dataset_name}'")

    # =========================================================================
    # 1. LOAD DIM_CUSTOMER
    # =========================================================================
    # Build unique, deduplicated customer master profiles with velocity risk bands
    dim_customer_rows: List[dict] = []

    # Track the highest calculated risk profile per customer to assign to dimension
    customer_risk_map = {}
    for tx in txs:
        c_id = tx["customer_id"]
        current_band = tx["velocity_risk_band"]
        if c_id not in customer_risk_map or current_band == "High":
            customer_risk_map[c_id] = current_band

    for cust in custs:
        c_id = cust["customer_id"]
        dim_customer_rows.append({
            "customer_id": c_id,
            "onboarded_date": cust["onboarded_date"],
            "risk_rating": cust["risk_rating"],
            "country_code": cust["country_code"],
            "date_of_birth": cust["date_of_birth"],
            "pep_flag": cust["pep_flag"],
            "velocity_risk_band": customer_risk_map.get(c_id, "Low")
        })

    # Save mock target table
    cust_table_name = tables["dim_customer"]
    cust_file = f"bq_{dataset_name}_{cust_table_name}.csv"
    with open(cust_file, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=dim_customer_rows[0].keys())
        writer.writeheader()
        writer.writerows(dim_customer_rows)
    print(f"[SUCCESS] Loaded BigQuery Table: `{dataset_name}.{cust_table_name}` -> Saved local copy: {cust_file}")

    # =========================================================================
    # 2. LOAD FACT_TRANSACTIONS (Clustered)
    # =========================================================================
    fact_transaction_rows: List[dict] = []
    for tx in txs:
        fact_transaction_rows.append({
            "transaction_id": tx["transaction_id"],
            "customer_id": tx["customer_id"],
            "transaction_date": tx["transaction_date"],
            "amount_gbp": tx["amount_gbp"],
            "is_refund": tx["is_refund"],
            "currency_unit": tx["currency_unit"],
            "channel": tx["channel"],
            "counterparty_id": tx.get("counterparty_id"),
            "branch_code": tx.get("branch_code"),
            "txn_count_7d": tx["txn_count_7d"],
            "total_val_30d": tx["total_val_30d"]
        })

    # Emulate Clustering sorting optimization mandated by rules
    # Sorting by customer_id or risk optimization forces clustered scan behaviors
    fact_transaction_rows = sorted(fact_transaction_rows, key=lambda x: x["customer_id"])

    tx_table_name = tables["fact_transactions"]
    tx_file = f"bq_{dataset_name}_{tx_table_name}.csv"
    with open(tx_file, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.DictWriter(f, fieldnames=fact_transaction_rows[0].keys())
        writer.writeheader()
        writer.writerows(fact_transaction_rows)
    print(
        f"[SUCCESS] Loaded BigQuery Table: `{dataset_name}.{tx_table_name}` (Clustered by customer_id) -> Saved local copy: {tx_file}")

    # =========================================================================
    # 3. LOAD MART_HIGH_RISK_ACTIVITY (Partitioned on transaction_date)
    # =========================================================================
    # Filters transactions strictly to where is_pep_transaction == True OR velocity_risk_band == 'High'
    mart_rows: List[dict] = []

    for tx in txs:
        if tx["is_pep_transaction"] or tx["velocity_risk_band"] == "High":
            mart_rows.append({
                "transaction_id": tx["transaction_id"],
                "customer_id": tx["customer_id"],
                "transaction_date": tx["transaction_date"],
                "amount_gbp": tx["amount_gbp"],
                "is_pep_transaction": tx["is_pep_transaction"],
                "velocity_risk_band": tx["velocity_risk_band"],
                "channel": tx["channel"]
            })

    # Emulate Partitioning layout optimization mandated by rules
    # In BigQuery, partitioning physical layout blocks data chronologically by date
    if mart_rows:
        mart_rows = sorted(mart_rows, key=lambda x: x["transaction_date"])

        mart_table_name = tables["mart_high_risk"]
        mart_file = f"bq_{dataset_name}_{mart_table_name}.csv"
        with open(mart_file, mode='w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=mart_rows[0].keys())
            writer.writeheader()
            writer.writerows(mart_rows)
        print(
            f"[SUCCESS] Loaded BigQuery Mart: `{dataset_name}.{mart_table_name}` (Partitioned on transaction_date) -> Saved local copy: {mart_file}")
    else:
        print("[INFO] High risk mart load complete. Zero transactions flagged.")

    print(f"\n[SUMMARY] Analytical Model Successfully Deployed inside BigQuery Storage Engine.")