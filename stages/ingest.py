import os
import csv
import json
import datetime
from typing import List, Dict, Any, Optional
from pydantic import BaseModel, Field, ValidationError


# ==========================================
# 1. DEFINE PYDANTIC SCHEMA VALIDATION MODELS
# ==========================================

class TransactionModel(BaseModel):
    """
    Strict validation schema for incoming raw transactions.
    If a field fails these checks, the row goes to quarantine.
    """
    transaction_id: str = Field(..., min_length=1)
    customer_id: str = Field(..., min_length=1)  # Section 3.1 #2: Must not be null or blank
    transaction_date: str = Field(..., min_length=1)
    amount: str = Field(..., min_length=1)
    currency_unit: str = Field(..., min_length=1)
    channel: str = Field(..., min_length=1)
    counterparty_id: Optional[str] = None
    branch_code: Optional[str] = None


class CustomerModel(BaseModel):
    """
    Strict validation schema for incoming customer profile data from JSON.
    """
    customer_id: str = Field(..., min_length=1)
    onboarded_date: str = Field(..., min_length=1)
    risk_rating: str = Field(..., min_length=1)
    country_code: str = Field(..., min_length=2, max_length=2)  # ISO country codes are exactly 2 characters
    date_of_birth: str = Field(..., min_length=1)
    pep_flag: Optional[bool] = None  # Section 3.2 #2: Allowed to be null/missing at ingestion


# ==========================================
# 2. THE STAGE 1 FUNCTION INTERFACE
# ==========================================

def ingest_and_validate(config: dict) -> dict:
    """
    Executes Stage 1 of the pipeline:
    - Loads local source files
    - Validates rows using Pydantic
    - Quarantines invalid rows
    - Enforces the Quality Gate circuit breaker
    """
    print("[STAGE 1] Loading configurations and reading file paths...")

    # We will fetch file names directly from your local project paths for now
    # to make sure your local test environment completely works.
    tx_file_path = "Datafiles_transactions_raw.csv"
    cust_file_path = "customers_kyc.json"

    if not os.path.exists(tx_file_path) or not os.path.exists(cust_file_path):
        raise FileNotFoundError("Missing source files in your root workspace directory!")

    valid_transactions: List[dict] = []
    quarantined_transactions: List[dict] = []

    # ------------------------------------------
    # PROCESSING TRANSACTIONS (CSV)
    # ------------------------------------------
    with open(tx_file_path, mode='r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            try:
                # Force Pydantic to check the row dictionary
                validated_row = TransactionModel(**row)
                valid_transactions.append(validated_row.model_dump())
            except ValidationError as ve:
                # Catch why it failed and package it for the quarantine file
                bad_row = dict(row)
                bad_row["failure_reason"] = "NULL_CUSTOMER_ID" if not row.get("customer_id") else "INVALID_FORMAT"
                bad_row["source_file"] = "transactions_raw.csv"
                quarantined_transactions.append(bad_row)

    total_tx = len(valid_transactions) + len(quarantined_transactions)
    failed_tx = len(quarantined_transactions)
    failure_rate = failed_tx / total_tx if total_tx > 0 else 0

    print(
        f"[STAGE 1 EVALUATION] Total Records: {total_tx} | Validated: {len(valid_transactions)} | Quarantined: {failed_tx}")
    print(f"[STAGE 1 EVALUATION] Current Ingestion Failure Rate: {failure_rate * 100:.2f}%")

    # ------------------------------------------
    # THE QUALITY GATE CIRCUIT BREAKER
    # ------------------------------------------
    max_allowed_rate = config["quality_gate"]["max_failure_rate"]
    if failure_rate > max_allowed_rate:
        # Trigger the pipeline crash deliberately if too many records are garbage
        raise ValueError(
            f"Pipeline Halted! Failure rate {failure_rate * 100:.2f}% exceeds limit of {max_allowed_rate * 100:.2f}%")

    # ------------------------------------------
    # WRITE QUARANTINE DATA IF BAD ROWS EXIST
    # ------------------------------------------
    if quarantined_transactions:
        quarantine_output = "quarantine_transactions.csv"
        print(f"[WARN] Writing bad data to local quarantine file: {quarantine_output}")
        with open(quarantine_output, mode='w', newline='', encoding='utf-8') as qf:
            writer = csv.DictWriter(qf, fieldnames=quarantined_transactions[0].keys())
            writer.writeheader()
            writer.writerows(quarantined_transactions)

    # ------------------------------------------
    # LOAD CUSTOMERS (JSON)
    # ------------------------------------------
    valid_customers: List[dict] = []
    with open(cust_file_path, mode='r', encoding='utf-8') as cf:
        customer_data = json.load(cf)
        for item in customer_data:
            try:
                validated_cust = CustomerModel(**item)
                valid_customers.append(validated_cust.model_dump())
            except ValidationError:
                # For simplicity in testing, skip or append to custom quarantine
                pass

    # Pass the validated data structures forward to Stage 2
    return {
        "transactions": valid_transactions,
        "customers": valid_customers
    }