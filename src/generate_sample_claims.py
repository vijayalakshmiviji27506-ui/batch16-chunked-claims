################################################################################
# Script Name   : generate_sample_claims.py
# Objective     : Create a sample file of 250,000 prescription claims
# Created By    : Vijayalakshmi R
# Created Date  : 23/12/2026
# Modified By   : NIL
# Modified Date : NIL
#
# Comments:
#   1. Writes 250,000 claims to data/incoming/wholesaler_claims_250k.csv
#   2. Uses random.seed(42), so every run gives the same data
#   3. Adds messy territory values (mixed case and extra spaces)
#   4. Adds a few bad records (territory, quantity, rebate) and blank rebates
#   5. Creates a timestamped log file inside the logs folder
#
# Run Command (from the project folder):
#   python src/generate_sample_claims.py
#
# Pseudo Code:
#   1. Set the project paths
#   2. Create the required folders
#   3. Set up logging and write the start line
#   4. Fix the random seed
#   5. Open the CSV file and write the header
#   6. Pick a drug code and territory for each claim
#   7. Pick the quantity, price, rebate and date
#   8. Add a small share of bad values
#   9. Write each row to the CSV
#  10. Log the row count and write the end line
################################################################################

# ------------------------------------------------------------------------------
# Libraries used in this script (all are built into Python)
# ------------------------------------------------------------------------------
import csv                        # writes the rows into the CSV file
import logging                    # writes messages to the screen and the log file
import random                     # creates random drug, territory, quantity and price
import sys                        # sys.stdout is used to show the logs on the screen
from datetime import date, datetime, timedelta
# date = start date of claims, datetime = log date and time,
# timedelta = adds a number of days to a date
from pathlib import Path          # handles file and folder paths

# Step 1: project paths
# BASE_DIR is the main project folder (one level above src),
# so the script works from whichever folder you run it
BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_CSV = BASE_DIR / "data" / "incoming" / "wholesaler_claims_250k.csv"
LOG_DIR = BASE_DIR / "logs"
TOTAL_ROWS = 250000

# price band (min, max) in USD for each drug
PRICE_BANDS = {
    "DRG-ONC-01": (450.00, 1200.00),
    "DRG-IMM-02": (300.00, 900.00),
    "DRG-CRD-03": (45.00, 120.00),
    "DRG-NEU-04": (150.00, 500.00),
    "DRG-ONC-05": (450.00, 1200.00),
}
TERRITORIES = ["NORTH", "SOUTH", "EAST", "WEST"]


def setup_logging():
    """Step 2 and 3: create folders and send logs to screen and file."""
    # exist_ok=True means no error if the folder is already there
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    OUTPUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    # Date and time in the file name, so each run gets a new log file
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = LOG_DIR / f"generate_sample_claims_{stamp}.log"
    # Every log message goes to two places: the log file and the screen
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.FileHandler(log_path), logging.StreamHandler(sys.stdout)],
    )


def messy(text):
    """Return the territory with random case and spaces."""
    # Real files are not clean, so we return values like ' north ' or 'East'.
    # The main script has to clean these later
    text = random.choice([text, text.lower(), text.title()])
    return random.choice([text, f" {text}", f"{text} ", f" {text} "])


def make_row(number):
    """Step 6 to 8: build one claim record."""
    # Pick any one of the 5 drugs
    drug = random.choice(list(PRICE_BANDS))

    # about 1% invalid territory
    # random.random() gives a number from 0 to 1,
    # so '< 0.01' is true for about 1 in 100 rows
    if random.random() < 0.01:
        territory = "UNKNOWN_ZONE"
    else:
        territory = messy(random.choice(TERRITORIES))

    # about 1% invalid quantity
    if random.random() < 0.01:
        qty = random.choice([0, -1, -2])
    else:
        qty = random.randint(1, 20)

    # Price is picked inside the range of that drug, with 2 decimals
    price = round(random.uniform(*PRICE_BANDS[drug]), 2)

    # about 5% blank rebate and 1% above the limit
    # One random number decides which kind of rebate this row gets
    chance = random.random()
    if chance < 0.05:
        rebate = ""
    elif chance < 0.06:
        rebate = round(random.uniform(25.1, 40.0), 2)
    else:
        rebate = round(random.uniform(0.0, 20.0), 2)

    # random date in 2026
    # Start from 1st January and add 0 to 364 days
    claim_date = date(2026, 1, 1) + timedelta(days=random.randint(0, 364))

    # claim_id is padded with zeros, for example CLM-000001.
    # The order here must match the CSV header
    return [f"CLM-{number:06d}", drug, territory, qty, price, rebate, claim_date.isoformat()]


def main():
    # Logging is set up first, so that everything after it is recorded
    setup_logging()
    logging.info("%s started at %s", Path(__file__).name, datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    # try / finally makes sure the end line is written even if there is an error
    try:
        # Step 4: same data on every run
        random.seed(42)

        # Step 5 and 9: write header, then one row at a time
        with OUTPUT_CSV.open("w", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(["claim_id", "drug_code", "territory", "vials_qty",
                             "unit_price_usd", "rebate_pct", "claim_date"])
            for number in range(1, TOTAL_ROWS + 1):
                writer.writerow(make_row(number))

        # Step 10: log the result
        logging.info("Created %d rows in %s", TOTAL_ROWS, OUTPUT_CSV)
    except Exception:
        logging.exception("Sample data generation failed")
        raise
    finally:
        logging.info("%s ended at %s", Path(__file__).name, datetime.now().strftime("%d/%m/%Y %H:%M:%S"))


if __name__ == "__main__":
    main()