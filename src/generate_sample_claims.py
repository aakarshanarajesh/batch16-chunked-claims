######################################################################
# Script Name  : generate_sample_claims.py
# Objective    : Generate 250,000 sample pharmaceutical claims
# Created By   : Aakarshana R
# Created Date : 24-12-2026
# Modified By  : Aakarshana R
# Modified Date: 24-12-2026
# Comments     : Generates reproducible claims with intentional anomalies
######################################################################

# Pseudocode:
# 1. Load configuration and initialize common logging.
# 2. Set a fixed random seed for reproducibility.
# 3. Define drug codes, territories and price ranges.
# 4. Generate individual claims with intentional anomalies.
# 5. Write the CSV header and records directly to disk.
# 6. Log generation progress and completion.

import csv                  # Reads and writes CSV files
import random               # Generates random sample values
import logging              # Records execution information
import sys                  # Provides standard output
import configparser         # Reads external INI configuration

from pathlib import Path    # Handles file and directory paths
from datetime import date, timedelta  # Handles date calculations


# ============================================================
# PART A: CONFIGURATION AND INITIALIZATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent.parent  # Finds project root

config = configparser.ConfigParser()  # Creates configuration reader

config_file = BASE_DIR / "config/settings.ini"  # Configuration file path

if not config.read(config_file):  # Checks whether configuration exists
    raise FileNotFoundError(config_file)  # Stops if configuration is missing

input_csv = BASE_DIR / config.get(
    "paths",                                      # Configuration section
    "input_csv",                                  # Configuration key
    fallback="data/incoming/wholesaler_claims_250k.csv"
)  # Retrieves dataset output path

log_file = BASE_DIR / config.get(
    "paths",
    "log_file",
    fallback="logs/chunked_processor.log"
)  # Retrieves common log file path

input_csv.parent.mkdir(
    parents=True, exist_ok=True
)  # Creates incoming directory if it does not exist

log_file.parent.mkdir(
    parents=True, exist_ok=True
)  # Creates logging directory if it does not exist

logging.basicConfig(
    level=logging.INFO,  # Records INFO and higher-level messages
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),  # Displays logs in terminal

        logging.FileHandler(
            log_file,          # Uses common log file
            mode="a",          # Appends without deleting existing logs
            encoding="utf-8"   # Specifies character encoding
        )
    ],
    force=True  # Replaces previous logging configuration
)

TOTAL_ROWS = 250000  # Total number of claims to generate

random.seed(42)  # Ensures identical random data across repeated executions


# ============================================================
# PART B: DEFINE SAMPLE DATA PARAMETERS
# ============================================================

DRUG_PRICES = {
    "DRG-ONC-01": (450.00, 1200.00),  # Oncology price range
    "DRG-IMM-02": (200.00, 700.00),   # Immunology price range
    "DRG-CRD-03": (45.00, 120.00),    # Cardiology price range
    "DRG-NEU-04": (150.00, 450.00),   # Neurology price range
    "DRG-ONC-05": (450.00, 1200.00)   # Oncology price range
}

DRUG_CODES = list(DRUG_PRICES.keys())  # Extracts drug codes from dictionary

TERRITORIES = [
    " north ",
    "South",
    " EAST ",
    "west"
]  # Introduces inconsistent casing and whitespace for cleansing

START_DATE = date(2026, 1, 1)  # Defines first date of the year 2026


# ============================================================
# PART C: GENERATE INDIVIDUAL CLAIMS
# ============================================================

def generate_claim(index):  # User-defined function to generate one claim

    claim_id = f"CLM-{index:06d}"  # Formats claim ID using six digits

    drug_code = random.choice(DRUG_CODES)  # Randomly selects a drug code

    territory = random.choice(TERRITORIES)  # Randomly selects a territory

    if random.random() < 0.01:  # Introduces approximately 1% invalid territories
        territory = "UNKNOWN_ZONE"  # Assigns invalid territory

    vials_qty = random.randint(1, 20)  # Generates integer quantity from 1 to 20

    if random.random() < 0.01:  # Introduces approximately 1% invalid quantities
        vials_qty = random.choice([0, -2])  # Assigns zero or negative quantity

    min_price, max_price = DRUG_PRICES[drug_code]  # Retrieves drug price limits

    unit_price = round(
        random.uniform(min_price, max_price), 2
    )  # Generates random price within limits and rounds to two decimals

    rebate_chance = random.random()  # Generates probability between 0 and 1

    if rebate_chance < 0.05:  # Introduces approximately 5% missing rebates

        rebate_pct = ""  # Assigns blank rebate value

    elif rebate_chance < 0.06:  # Introduces approximately 1% invalid rebates

        rebate_pct = round(
            random.uniform(26.0, 40.0), 2
        )  # Generates rebate above permitted maximum of 25%

    else:

        rebate_pct = round(
            random.uniform(0.0, 20.0), 2
        )  # Generates valid rebate percentage

    claim_date = START_DATE + timedelta(
        days=random.randint(0, 364)
    )  # Generates a random date within the calendar year 2026

    return [
        claim_id,
        drug_code,
        territory,
        vials_qty,
        unit_price,
        rebate_pct,
        claim_date.isoformat()  # Converts date into YYYY-MM-DD format
    ]  # Returns one complete claim as a list


# ============================================================
# PART D: WRITE CLAIMS INTO CSV
# ============================================================

def generate_sample_claims():  # Generates complete sample CSV

    logging.info("=" * 65)
    logging.info("SCRIPT: generate_sample_claims.py")

    logging.info("STEP 1 | Configuration and logging initialized")

    logging.info("STEP 2 | Random seed and sample parameters initialized")

    logging.info("STEP 3 | Sample claim generation started")

    with input_csv.open(
        "w",                # Opens file in write mode
        newline="",         # Prevents extra blank lines
        encoding="utf-8"    # Specifies character encoding
    ) as csv_file:

        writer = csv.writer(csv_file)  # Creates CSV writer

        writer.writerow([
            "claim_id",
            "drug_code",
            "territory",
            "vials_qty",
            "unit_price_usd",
            "rebate_pct",
            "claim_date"
        ])  # Writes CSV header

        for index in range(1, TOTAL_ROWS + 1):

            claim = generate_claim(index)  # Generates one claim

            writer.writerow(claim)  # Writes claim directly to CSV

            if index % 50000 == 0:  # Logs every 50,000 records

                logging.info("Generated %d records", index)

    logging.info("STEP 4 | CSV generation completed")

    logging.info(
        "STEP 5 | Total generated records: %d",
        TOTAL_ROWS
    )

    logging.info("Dataset saved to: %s", input_csv)

    logging.info("Sample data generation completed successfully")

    logging.info("=" * 65)
# ============================================================
# PART E: SCRIPT EXECUTION
# ============================================================

if __name__ == "__main__":  # Executes only when script is run directly

    try:

        generate_sample_claims()  # Calls main data generation function

    except Exception:  # Handles unexpected execution errors

        logging.exception("Sample data generation failed")

        sys.exit(1)  # Returns failure exit code