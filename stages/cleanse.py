import re
from datetime import datetime
from typing import List, Dict, Any


def parse_mixed_date(date_str: str) -> str:
    """
    Handles mixed date formats (DD/MM/YYYY and YYYY-MM-DD)
    Normalizes them to standard ISO format string: YYYY-MM-DD
    """
    date_str = date_str.strip()
    if "/" in date_str:
        # Converts DD/MM/YYYY to YYYY-MM-DD
        return datetime.strptime(date_str, "%d/%m/%Y").strftime("%Y-%m-%d")
    elif "-" in date_str:
        # Validates or reformats YYYY-MM-DD strings safely
        return datetime.strptime(date_str, "%Y-%m-%d").strftime("%Y-%m-%d")
    else:
        raise ValueError(f"Unparseable date format encountered: {date_str}")


def cleanse_and_standardise(ingested_data: dict) -> dict:
    """
    Executes Stage 2: Implements all data cleaning resolutions
    from Section 3 for both Transactions and Customers.
    """
    print("\n>>> [STAGE 2] Beginning Data Cleansing and Standardisation...")

    raw_txs = ingested_data["transactions"]
    raw_custs = ingested_data["customers"]

    # ==========================================
    # 1. CLEANSE TRANSACTIONS
    # ==========================================
    cleaned_transactions: List[dict] = []
    seen_tx_ids = set()

    for tx in raw_txs:
        tx_id = tx["transaction_id"]

        # Section 3.1 #1: Deduplicate - Keep first occurrence, ignore subsequent duplicates
        if tx_id in seen_tx_ids:
            continue
        seen_tx_ids.add(tx_id)

        # Section 3.1 #3: Clean Amount column
        raw_amt_str = tx["amount"]
        # Remove currency symbols (£) and commas (,) using regex
        clean_amt_str = re.sub(r"[£,]", "", raw_amt_str)
        float_amt = float(clean_amt_str)

        # Handle negative values as refunds
        if float_amt < 0:
            is_refund = True
            amount_gbp = abs(float_amt)
        else:
            is_refund = False
            amount_gbp = float_amt

        # Section 3.1 #4: Normalize transaction date
        norm_tx_date = parse_mixed_date(tx["transaction_date"])

        # Section 3.1 #5 & #6: Standardize currency and channels
        currency_unit = "GBP"  # Force standard canonical token code
        channel = tx["channel"].strip().upper()
        if channel not in ["ONLINE", "BRANCH", "MOBILE", "ATM"]:
            channel = "UNKNOWN"

        # Construct the clean transaction record payload
        clean_tx = {
            "transaction_id": tx_id,
            "customer_id": tx["customer_id"],
            "transaction_date": norm_tx_date,
            "amount_gbp": amount_gbp,
            "is_refund": is_refund,
            "currency_unit": currency_unit,
            "channel": channel,
            "counterparty_id": tx.get("counterparty_id"),
            "branch_code": tx.get("branch_code") if tx.get("branch_code") else None
        }
        cleaned_transactions.append(clean_tx)

    # ==========================================
    # 2. CLEANSE CUSTOMERS
    # ==========================================
    # Section 3.2 #1: Deduplicate Customer profiles based on newest onboarded_date
    # First sort everyone by onboarded_date ascending, so the newest profile overwrites older profiles in a dict map
    sorted_custs = sorted(
        raw_custs,
        key=lambda x: parse_mixed_date(x["onboarded_date"])
    )

    customer_map = {}
    for cust in sorted_custs:
        cust_id = cust["customer_id"]

        # Section 3.2 #2: Default missing or null pep_flag parameters to False
        pep_flag = cust.get("pep_flag")
        if pep_flag is None:
            pep_flag = False

        # Section 3.2 #3: Normalize risk rating casing to Title Case
        raw_risk = cust["risk_rating"].strip().upper()
        if raw_risk in ["HIGH", "H"]:
            risk_rating = "High"
        elif raw_risk in ["MEDIUM", "M"]:
            risk_rating = "Medium"
        elif raw_risk in ["LOW", "L"]:
            risk_rating = "Low"
        else:
            risk_rating = "Medium"  # Default missing/unknown cases to Medium

        # Section 3.2 #5: Normalize Date of Birth
        norm_dob = parse_mixed_date(cust["date_of_birth"])

        customer_map[cust_id] = {
            "customer_id": cust_id,
            "onboarded_date": parse_mixed_date(cust["onboarded_date"]),
            "risk_rating": risk_rating,
            "country_code": cust["country_code"].strip().upper(),
            "date_of_birth": norm_dob,
            "pep_flag": pep_flag
        }

    cleaned_customers = list(customer_map.values())

    print(f"[SUCCESS] Stage 2 Processing Metrics:")
    print(f" -> Cleaned & Deduplicated Transactions: {len(cleaned_transactions)}")
    print(f" -> Cleaned & Deduplicated Customer Profiles: {len(cleaned_customers)}")

    return {
        "transactions": cleaned_transactions,
        "customers": cleaned_customers
    }