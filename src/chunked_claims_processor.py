################################################################################
# Script Name   : chunked_claims_processor.py
# Objective     : Process a daily file of 250,000 prescription claims in small
#                 batches of 10,000 rows so that memory does not run out.
#                 Each batch is checked, bad records are saved to a quarantine
#                 file, and sales totals for every territory and drug code are
#                 loaded into the database.
# Created By    : Vijayalakshmi R
# Created Date  : 23/12/2026
# Modified By   : NIL
# Modified Date : NIL
#
# Comments:
#   1. Reads the claims CSV in batches of 10,000 rows using a generator
#   2. Cleans and validates each batch
#   3. Appends rejected rows to output/quarantined_claims.csv
#   4. Totals sales by territory and drug code, then loads them into the database
#   5. Logs the record balance, execution time and peak memory
#
# Run Commands (from the project folder):
#   python src/chunked_claims_processor.py
#
# Pseudo Code:
#   1. Read the settings from config/settings.ini
#   2. Create folders and set up logging
#   3. Start the timer and memory tracking
#   4. Connect to the database and create the table
#   5. Delete the old quarantine file
#   6. Read the CSV chunk by chunk
#   7. Clean and validate each chunk
#   8. Quarantine bad rows and add good rows to the totals
#   9. Load the summary into the database
#  10. Check the balance and log time and memory
################################################################################

# ------------------------------------------------------------------------------
# Libraries used in this script
# ------------------------------------------------------------------------------
import configparser               # reads the settings from settings.ini
import logging                    # writes messages to the screen and the log file
import math                       # math.ceil rounds up to get the total number of chunks
import sys                        # sys.stdout is used to show the logs on the screen
import time                       # perf_counter measures how long the script runs
import tracemalloc                # measures the peak memory used by Python
from datetime import datetime     # current date and time for the log file
from pathlib import Path          # handles file and folder paths

import pandas as pd               # reads the CSV in chunks, cleans and groups the data
from sqlalchemy import URL, create_engine, text
# URL builds the database address, create_engine makes the connection,
# text lets us run normal SQL statements
# (psycopg2-binary is not imported here, SQLAlchemy uses it to talk to PostgreSQL)

# Main project folder. All other paths start from here
BASE_DIR = Path(__file__).resolve().parent.parent
TABLE_NAME = "stg_claims_territory_summary"


# ==============================================================================
# PART A: Configuration, Logging and Instrumentation
# ==============================================================================
def load_config():
    """Step 1: read settings.ini. Fallbacks are used for missing keys."""
    # Settings are kept outside the code, so we can change them
    # without editing the script
    config = configparser.ConfigParser()
    # Read the settings file from the config folder
    config.read(BASE_DIR / "config" / "settings.ini")

    # Default paths, used only if a path is missing in settings.ini
    paths = {
        "input_csv": "data/incoming/wholesaler_claims_250k.csv",
        "quarantine_csv": "output/quarantined_claims.csv",
        "sql_init_file": "sql/create_claims_summary_table.sql",
        "log_file": "logs/chunked_processor.log",
    }
    # Turn each path from the settings into a full path
    settings = {key: BASE_DIR / config.get("paths", key, fallback=value)
                for key, value in paths.items()}

    # Chunk size, rebate limit and allowed territories
    settings["chunk_size"] = config.getint("processing", "chunk_size", fallback=10000)
    settings["max_rebate"] = config.getfloat("processing", "max_rebate_pct", fallback=25.0)
    territories = config.get("processing", "valid_territories", fallback="NORTH,SOUTH,EAST,WEST")
    settings["territories"] = [t.strip().upper() for t in territories.split(",")]

    # Database login details (the real password stays in settings.ini)
    defaults = {"host": "localhost", "port": "5432", "dbname": "pharma_ops_db",
                "user": "pharma_admin", "password": ""}
    settings["db"] = {key: config.get("database", key, fallback=value)
                      for key, value in defaults.items()}
    # Send all settings back as one dictionary
    return settings


def setup_logging(settings):
    """Step 2: create folders and log to screen and a timestamped file."""
    # Create the logs, output and data folders if they are missing
    log_file = settings["log_file"]
    for folder in (log_file.parent, settings["quarantine_csv"].parent, settings["input_csv"].parent):
        folder.mkdir(parents=True, exist_ok=True)

    # Add date and time to the log file name, so old logs are not mixed up
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_path = log_file.with_name(f"{log_file.stem}_{stamp}.log")
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        handlers=[logging.FileHandler(log_path), logging.StreamHandler(sys.stdout)],
    )


def init_database(settings):
    """Step 4: connect to PostgreSQL (or SQLite) and create the table."""
    db = settings["db"]
    # First try PostgreSQL. connect() checks that it really works
    try:
        url = URL.create("postgresql+psycopg2", username=db["user"], password=db["password"],
                         host=db["host"], port=int(db["port"]), database=db["dbname"])
        engine = create_engine(url)
        with engine.connect():
            pass
        logging.info("Connected to PostgreSQL")
    except Exception as error:
        # fallback allowed by the task when PostgreSQL is not available
        logging.warning("PostgreSQL not available (%s). Using SQLite fallback.", type(error).__name__)
        sqlite_path = BASE_DIR / "data" / "pharma_ops.db"
        engine = create_engine(f"sqlite:///{sqlite_path}")

    # Run the .sql file. It creates the table only if it is not there
    create_sql = settings["sql_init_file"].read_text()
    with engine.begin() as conn:
        conn.execute(text(create_sql))
    return engine


# ==============================================================================
# PART B: Generator-Based Chunked Reader
# ==============================================================================
def stream_claims_chunks(csv_path: Path, chunk_size: int):
    """Step 6: yield one chunk at a time with its number (starts at 1)."""
    # chunksize makes pandas read only that many rows at a time.
    # 'yield' hands over one chunk, waits, then continues with the next one
    reader = pd.read_csv(csv_path, chunksize=chunk_size)
    for chunk_index, chunk_df in enumerate(reader, start=1):
        yield chunk_index, chunk_df


# ==============================================================================
# PART C: Cleansing, Validation and Quarantine
# ==============================================================================
def clean_and_validate(df, settings):
    """Step 7: clean the chunk and mark a rejection reason for bad rows."""
    # Part C - Step 1: field normalization
    # Example: ' north ' becomes 'NORTH'
    for column in ("territory", "drug_code"):
        df[column] = df[column].fillna("").astype(str).str.strip().str.upper()

    # Part C - Step 2 and 3: fill blank rebate and cast data types
    # A blank rebate becomes 0. A wrong quantity also becomes 0,
    # so it gets rejected by the rules below
    df["rebate_pct"] = pd.to_numeric(df["rebate_pct"], errors="coerce").fillna(0.0).astype(float)
    df["vials_qty"] = pd.to_numeric(df["vials_qty"], errors="coerce").fillna(0).astype(int)
    df["unit_price_usd"] = df["unit_price_usd"].astype(float)

    # Part C - Step 4: business rules (first failed rule is the reason)
    # An empty reason means the row is good
    df["rejection_reason"] = ""
    rules = [
        ("INVALID_QTY", df["vials_qty"] <= 0),
        ("REBATE_OUT_OF_RANGE", (df["rebate_pct"] < 0) | (df["rebate_pct"] > settings["max_rebate"])),
        ("INVALID_TERRITORY", ~df["territory"].isin(settings["territories"])),
    ]
    # A reason is filled only if it is still empty,
    # so every bad row gets exactly one reason
    for reason, failed in rules:
        df.loc[failed & (df["rejection_reason"] == ""), "rejection_reason"] = reason
    return df


# ==============================================================================
# PART D: Running Aggregation and Database Load
# ==============================================================================
def add_to_summary(summary, valid_df):
    """Step 8: calculate sales and add this chunk to the running totals."""
    # Gross = quantity x price. Net = gross after removing the rebate
    gross = valid_df["vials_qty"] * valid_df["unit_price_usd"]
    valid_df = valid_df.assign(
        gross_sales_usd=gross,
        net_sales_usd=gross * (1 - valid_df["rebate_pct"] / 100.0),
    )
    # Total this chunk for each territory + drug pair
    grouped = valid_df.groupby(["territory", "drug_code"]).agg(
        claim_count=("claim_id", "count"),
        total_vials=("vials_qty", "sum"),
        gross_sales_usd=("gross_sales_usd", "sum"),
        net_sales_usd=("net_sales_usd", "sum"),
    )
    # only the small totals are kept, never the raw chunks
    # Add this chunk's totals to the totals of earlier chunks.
    # There are at most 20 pairs, so this stays very small
    for key, row in grouped.to_dict("index").items():
        totals = summary.setdefault(key, dict.fromkeys(row, 0))
        for name, value in row.items():
            totals[name] += value


def load_summary(engine, summary):
    """Step 9: empty the table and insert the new totals in one transaction."""
    # Convert the totals into a list of rows and round the money to 2 decimals
    rows = []
    for (territory, drug_code), totals in sorted(summary.items()):
        rows.append({
            "territory": territory,
            "drug_code": drug_code,
            "claim_count": int(totals["claim_count"]),
            "total_vials": int(totals["total_vials"]),
            "gross_sales_usd": round(float(totals["gross_sales_usd"]), 2),
            "net_sales_usd": round(float(totals["net_sales_usd"]), 2),
        })

    # SQLite has no TRUNCATE command
    clear_sql = "DELETE FROM " if engine.dialect.name == "sqlite" else "TRUNCATE TABLE "
    # The :names are filled from each row's values
    insert_sql = text(f"""
        INSERT INTO {TABLE_NAME}
            (territory, drug_code, claim_count, total_vials, gross_sales_usd, net_sales_usd)
        VALUES
            (:territory, :drug_code, :claim_count, :total_vials, :gross_sales_usd, :net_sales_usd)
    """)
    with engine.begin() as conn:
        # Old data is removed and new data is added together.
        # If anything fails, the database undoes both
        conn.execute(text(clear_sql + TABLE_NAME))
        if rows:
            conn.execute(insert_sql, rows)
    logging.info("Loaded %d summary rows into %s", len(rows), TABLE_NAME)


def run_pipeline(settings):
    # Part A: Step 3 - start memory tracking and timer
    tracemalloc.start()
    start_time = time.perf_counter()
    engine = init_database(settings)

    # Part B: Step 5 - remove the old quarantine file
    input_csv = settings["input_csv"]
    quarantine_csv = settings["quarantine_csv"]
    # We append to this file, so last run's rows must be removed first
    quarantine_csv.unlink(missing_ok=True)

    # count lines (one at a time) to show "Chunk x/25"
    with input_csv.open() as file:
        data_rows = sum(1 for _ in file) - 1
    total_chunks = math.ceil(data_rows / settings["chunk_size"])

    # Running totals and counters, updated after every chunk
    summary = {}
    total_rows = total_valid = total_bad = 0
    write_header = True

    # Main loop: clean, split, save bad rows, total good rows
    for index, chunk in stream_claims_chunks(input_csv, settings["chunk_size"]):
        chunk = clean_and_validate(chunk, settings)
        # Split the chunk into bad rows and good rows
        is_bad = chunk["rejection_reason"] != ""
        bad_df = chunk[is_bad]
        valid_df = chunk[~is_bad].drop(columns="rejection_reason")

        # Part C: append bad rows, header only the first time
        if not bad_df.empty:
            bad_df.to_csv(quarantine_csv, mode="a", header=write_header, index=False)
            write_header = False

        # Part D: update running totals
        add_to_summary(summary, valid_df)

        total_rows += len(chunk)
        total_valid += len(valid_df)
        total_bad += len(bad_df)
        logging.info("Chunk %d/%d | rows=%d | valid=%d | quarantined=%d",
                     index, total_chunks, len(chunk), len(valid_df), len(bad_df))

    load_summary(engine, summary)

    # ==========================================================================
    # PART E: Reconciliation Audit and Performance Report
    # ==========================================================================
    # Step 10: both checks must pass
    # Check 1: total rows = valid + quarantined
    # Check 2: sum of claim_count = valid rows
    claim_sum = sum(totals["claim_count"] for totals in summary.values())
    balanced = total_rows == total_valid + total_bad and claim_sum == total_valid
    logging.info("Status: %s | Total: %d | Valid: %d | Quarantined: %d",
                 "BALANCED" if balanced else "NOT BALANCED", total_rows, total_valid, total_bad)
    logging.info("Sum of claim_count: %d | Valid rows: %d", claim_sum, total_valid)

    # get_traced_memory() returns (current, peak). [1] is the peak, in bytes
    elapsed = time.perf_counter() - start_time
    peak_mb = tracemalloc.get_traced_memory()[1] / (1024 * 1024)
    tracemalloc.stop()
    logging.info("Execution Time: %.2f seconds", elapsed)
    logging.info("Peak Memory Usage: %.2f MB", peak_mb)


def main():
    # The program starts here: read settings, set up logs, run the pipeline
    settings = load_config()
    setup_logging(settings)
    logging.info("%s started at %s", Path(__file__).name, datetime.now().strftime("%d/%m/%Y %H:%M:%S"))
    try:
        run_pipeline(settings)
    except Exception:
        logging.exception("Pipeline failed")
        raise
    finally:
        # always the last line, even if the run fails
        logging.info("%s ended at %s", Path(__file__).name, datetime.now().strftime("%d/%m/%Y %H:%M:%S"))


if __name__ == "__main__":
    main()