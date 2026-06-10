import sys
import yaml
from stages.ingest import ingest_and_validate
# Downstream stages imported as placeholders for now
from stages.cleanse import cleanse_and_standardise
from stages.enrich import enrich_data
from stages.load import load_to_bigquery

def load_pipeline_config(config_path: str = "config.yaml") -> dict:
    """
    Loads and parses the centralized YAML configuration file.
    Ensures zero hardcoded variables exist within the pipeline modules.
    """
    try:
        with open(config_path, "r") as file:
            return yaml.safe_load(file)
    except FileNotFoundError:
        print(f"CRITICAL ERROR: Configuration file missing at '{config_path}'")
        sys.exit(1)
    except yaml.YAMLError as e:
        print(f"CRITICAL ERROR: Failed to parse configuration YAML: {e}")
        sys.exit(1)

def run_pipeline():
    """
    Central pipeline coordinator controlling execution flow and quality checking.
    """
    print("=" * 60)
    print("STARTING CRIMEFLOW ECONOMIC CRIME DATA PIPELINE")
    print("=" * 60)

    # 1. Load Configurations
    config = load_pipeline_config()
    print("[INFO] Project configuration matrix successfully initialized.")

    # 2. Execute Stage 1: Ingestion & Verification
    print("\n>>> [STAGE 1] Initiating Ingestion and Data Schema Validation...")
    try:
        ingested_data = ingest_and_validate(config)
        print("[SUCCESS] Stage 1 complete. Data passed quality gate boundaries.")
    except ValueError as gate_error:
        print(f"\n[PIPELINE HALTED] Quality gate triggered a system break!")
        print(f"Reason: {str(gate_error)}")
        sys.exit(1)
    except Exception as e:
        print(f"\n[CRITICAL FAILURE] Stage 1 encountered an unhandled error: {e}")
        sys.exit(1)

    # 3. Execute Stage 2: Cleansing & Standardization
    try:
        cleaned_data = cleanse_and_standardise(ingested_data)
        print("[SUCCESS] Stage 2 complete. Master profiles standardized.")
    except Exception as e:
        print(f"\n[CRITICAL FAILURE] Stage 2 encountered an error: {e}")
        sys.exit(1)

    # 4. Execute Stage 3: Feature Enrichment
    try:
        enriched_data = enrich_data(cleaned_data, config)
        print("[SUCCESS] Stage 3 complete. Financial risk vectors computed.")
    except Exception as e:
        print(f"\n[CRITICAL FAILURE] Stage 3 encountered an error: {e}")
        sys.exit(1)

    # 5. Execute Stage 4: Warehouse Loading
    try:
        load_to_bigquery(enriched_data, config)
        print("[SUCCESS] Stage 4 complete. Core analytical tables populated.")
    except Exception as e:
        print(f"\n[CRITICAL FAILURE] Stage 4 encountered an error: {e}")
        sys.exit(1)

    # 6. Success Termination
    print("\n" + "=" * 60)
    print("PIPELINE COMPLETED SUCCESSFULLY (Local Test Frame)")
    print("=" * 60)

if __name__ == "__main__":
    run_pipeline()