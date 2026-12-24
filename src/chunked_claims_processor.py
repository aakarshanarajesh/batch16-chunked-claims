######################################################################
# Script Name  : chunked_claims_processor.py
# Objective    : Process large pharmaceutical claims in bounded memory
# Created By   : Aakarshana R
# Created Date : 24-12-2026
# Modified By  : Aakarshana R
# Modified Date: 24-12-2026
# Comments     : Generator-based streaming, quarantine, aggregation,
#                atomic database loading and reconciliation
######################################################################

# Pseudocode:
# 1. Load configuration and initialize common logging and database.
# 2. Start memory monitoring and execution timer.
# 3. Remove previous quarantine output.
# 4. Stream source CSV using a chunk-based generator.
# 5. Normalize fields, impute rebates and cast numeric values.
# 6. Validate records and append rejected rows to quarantine.
# 7. Calculate revenue and maintain running group-wise totals.
# 8. Verify source, valid, quarantine and aggregated record counts.
# 9. Atomically load consolidated summary into PostgreSQL.
# 10. Log execution time, peak memory and final audit results.

import configparser  # Reads external INI configuration files
import logging       # Records execution information and errors
import sys           # Provides standard output and exit codes
import time          # Measures execution duration
import tracemalloc   # Tracks Python memory allocations

from pathlib import Path  # Handles file and directory paths

import pandas as pd  # Performs chunk-wise data processing

from sqlalchemy import create_engine, URL  # Creates database connection


# ============================================================
# PART A: CONFIGURATION, LOGGING AND INSTRUMENTATION
# ============================================================

def load_configuration():  # User-defined function to load configuration

    base_dir = Path(__file__).resolve().parent.parent  # Finds project root

    config = configparser.ConfigParser()  # Creates configuration reader

    config_file = base_dir / "config/settings.ini"  # Configuration file path

    if not config.read(config_file):  # Checks whether configuration was read

        raise FileNotFoundError(config_file)  # Stops if configuration is missing

    input_csv = base_dir / config.get(
        "paths",
        "input_csv",
        fallback="data/incoming/wholesaler_claims_250k.csv"
    )  # Retrieves source dataset path

    quarantine_csv = base_dir / config.get(
        "paths",
        "quarantine_csv",
        fallback="output/quarantined_claims.csv"
    )  # Retrieves quarantine output path

    sql_init_file = base_dir / config.get(
        "paths",
        "sql_init_file",
        fallback="sql/create_claims_summary_table.sql"
    )  # Retrieves SQL schema file path

    log_file = base_dir / config.get(
        "paths",
        "log_file",
        fallback="logs/chunked_processor.log"
    )  # Retrieves common log file used by both scripts

    chunk_size = config.getint(
        "processing",
        "chunk_size",
        fallback=10000
    )  # Reads chunk size as integer

    max_rebate_pct = config.getfloat(
        "processing",
        "max_rebate_pct",
        fallback=25.0
    )  # Reads maximum permitted rebate as float

    valid_territories = {
        territory.strip().upper()
        for territory in config.get(
            "processing",
            "valid_territories",
            fallback="NORTH,SOUTH,EAST,WEST"
        ).split(",")
    }  # Splits territory string and creates standardized set

    if chunk_size <= 0:  # Ensures chunk size is a positive number

        raise ValueError("Chunk size must be positive")

    for path in [input_csv, quarantine_csv, log_file]:  # Iterates required paths

        path.parent.mkdir(
            parents=True, exist_ok=True
        )  # Creates required parent directories if missing

    return (
        config,
        input_csv,
        quarantine_csv,
        sql_init_file,
        log_file,
        chunk_size,
        max_rebate_pct,
        valid_territories
    )  # Returns all configuration values to main function


def setup_logging(log_file):  # User-defined function for unified logging

    logging.basicConfig(
        level=logging.INFO,  # Records INFO and higher-level messages

        format="%(asctime)s | %(levelname)s | %(message)s",

        handlers=[
            logging.FileHandler(
                log_file,          # Uses common log file
                mode="a",          # Preserves sample generator logs
                encoding="utf-8"   # Specifies character encoding
            ),

            logging.StreamHandler(sys.stdout)  # Displays logs in terminal
        ],

        force=True  # Replaces previous logging configuration
    )


def initialize_database(config, sql_init_file):  # Initializes PostgreSQL

    database_url = URL.create(
        drivername="postgresql+psycopg2",  # Specifies database driver

        username=config.get(
            "database", "user"
        ),  # Reads database username from configuration

        password=config.get(
            "database", "password"
        ),  # Reads database password without hardcoding

        host=config.get(
            "database", "host", fallback="localhost"
        ),  # Retrieves database server address

        port=config.getint(
            "database", "port", fallback=5432
        ),  # Retrieves PostgreSQL port number

        database=config.get(
            "database", "dbname", fallback="pharma_ops_db"
        )  # Retrieves database name
    )

    engine = create_engine(database_url)  # Creates SQLAlchemy engine

    sql_script = sql_init_file.read_text(
        encoding="utf-8"
    )  # Reads SQL schema file as text

    try:

        with engine.begin() as conn:  # Starts database transaction

            conn.exec_driver_sql("SELECT 1")  # Tests database connectivity

            conn.exec_driver_sql(sql_script)  # Executes table creation SQL

    except Exception:

        engine.dispose()  # Releases engine if initialization fails

        raise  # Passes error to main exception handler

    logging.info("Database initialization completed")

    return engine  # Returns initialized database engine


# ============================================================
# PART B: GENERATOR-BASED CHUNKED READER
# ============================================================

def stream_claims_chunks(csv_path: Path, chunk_size: int):
    # User-defined generator function for memory-safe CSV reading

    with pd.read_csv(
        csv_path,             # Specifies source CSV location
        chunksize=chunk_size  # Reads only configured number of rows per batch
    ) as reader:              # Automatically closes CSV reader after processing

        for chunk_index, chunk_df in enumerate(
            reader,
            start=1
        ):  # Enumerate assigns a sequential number to every chunk

            yield chunk_index, chunk_df  # Produces current chunk and pauses function


def reset_quarantine_file(quarantine_csv):  # Removes previous quarantine output

    if quarantine_csv.exists():  # Checks whether previous CSV exists

        quarantine_csv.unlink()  # Deletes previous quarantine file

        logging.info("Previous quarantine file removed")


# ============================================================
# PART C: CLEANSING, VALIDATION AND QUARANTINE
# ============================================================

def clean_and_validate_chunk(
    chunk_df,
    max_rebate_pct,
    valid_territories
):  # User-defined function to cleanse and validate one chunk

    chunk_df["territory"] = (
        chunk_df["territory"]
        .str.strip()  # Removes leading and trailing whitespace
        .str.upper()  # Converts territory into uppercase
    )

    chunk_df["drug_code"] = (
        chunk_df["drug_code"]
        .str.strip()  # Removes unwanted spaces
        .str.upper()  # Standardizes drug code casing
    )

    chunk_df["rebate_pct"] = (
        chunk_df["rebate_pct"]
        .replace(r"^\s*$", pd.NA, regex=True)  # Converts whitespace-only values to missing
        .fillna(0.0)                         # Replaces missing rebates with zero
        .astype("float64")                   # Converts rebate into floating-point type
    )

    chunk_df["vials_qty"] = (
        chunk_df["vials_qty"].astype("int64")
    )  # Converts vial quantity into signed integer

    chunk_df["unit_price_usd"] = (
        chunk_df["unit_price_usd"].astype("float64")
    )  # Converts unit price into floating-point type

    mask_qty = (
        chunk_df["vials_qty"] <= 0
    )  # Identifies records with zero or negative quantities

    mask_rebate = (
        (chunk_df["rebate_pct"] < 0.0)
        | (chunk_df["rebate_pct"] > max_rebate_pct)
    )  # OR operator identifies rebates outside allowed range

    mask_territory = (
        ~chunk_df["territory"].isin(valid_territories)
    )  # isin checks membership and tilde reverses Boolean result

    invalid_mask = (
        mask_qty | mask_rebate | mask_territory
    )  # Marks record invalid if any business rule fails

    chunk_df["rejection_reason"] = ""  # Creates empty rejection reason column

    chunk_df.loc[
        mask_qty,
        "rejection_reason"
    ] = "INVALID_QTY"  # Assigns first-priority rejection reason

    chunk_df.loc[
        mask_rebate & ~mask_qty,
        "rejection_reason"
    ] = "REBATE_OUT_OF_RANGE"  # Assigns rebate reason only if quantity is valid

    chunk_df.loc[
        mask_territory & ~mask_qty & ~mask_rebate,
        "rejection_reason"
    ] = "INVALID_TERRITORY"  # Assigns territory reason if other rules pass

    quarantine_df = chunk_df[
        invalid_mask
    ].copy()  # Extracts invalid records into separate DataFrame

    valid_df = chunk_df[
        ~invalid_mask
    ].drop(
        columns=["rejection_reason"]
    ).copy()  # Extracts valid records and removes unnecessary rejection column

    return valid_df, quarantine_df  # Returns valid and invalid DataFrames


def append_quarantine(
    quarantine_df,
    quarantine_csv,
    first_write
):  # User-defined function to export invalid records incrementally

    if not quarantine_df.empty:  # Checks whether current chunk has invalid records

        quarantine_df.to_csv(
            quarantine_csv,       # Specifies quarantine output location

            mode="a",             # Appends records without overwriting old records

            header=first_write,   # Writes header only during first successful write

            index=False,          # Prevents DataFrame index from being exported

            encoding="utf-8"      # Specifies character encoding
        )

        first_write = False  # Prevents repeated headers in subsequent chunks

    return first_write  # Returns updated header-writing status


# ============================================================
# PART D: RUNNING AGGREGATION AND ATOMIC DATABASE LOAD
# ============================================================

def aggregate_chunk(valid_df, running_summary):
    # User-defined function to calculate and aggregate current chunk

    valid_df["gross_sales_usd"] = (
        valid_df["vials_qty"]
        * valid_df["unit_price_usd"]
    )  # Calculates gross revenue before rebate

    valid_df["net_sales_usd"] = (
        valid_df["gross_sales_usd"]
        * (1 - valid_df["rebate_pct"] / 100.0)
    )  # Calculates net revenue after rebate deduction

    chunk_summary = valid_df.groupby(
        ["territory", "drug_code"]  # Groups records by territory and drug code
    ).agg(
        claim_count=("claim_id", "size"),  # Counts records in each group

        total_vials=("vials_qty", "sum"),  # Calculates total vial quantity

        gross_sales_usd=("gross_sales_usd", "sum"),  # Adds gross revenue

        net_sales_usd=("net_sales_usd", "sum")  # Adds net revenue

    ).reset_index()  # Converts grouped index values into normal columns

    for row in chunk_summary.itertuples(
        index=False
    ):  # Iterates through aggregated rows as named tuples

        key = (
            row.territory,
            row.drug_code
        )  # Creates composite dictionary key using territory and drug code

        if key not in running_summary:  # Checks whether group appears first time

            running_summary[key] = {
                "claim_count": 0,
                "total_vials": 0,
                "gross_sales_usd": 0.0,
                "net_sales_usd": 0.0
            }  # Initializes running totals for new group

        running_summary[key]["claim_count"] += (
            int(row.claim_count)
        )  # Adds current chunk claim count to existing total

        running_summary[key]["total_vials"] += (
            int(row.total_vials)
        )  # Adds current chunk vial quantity to existing total

        running_summary[key]["gross_sales_usd"] += (
            float(row.gross_sales_usd)
        )  # Adds current chunk gross revenue to existing total

        running_summary[key]["net_sales_usd"] += (
            float(row.net_sales_usd)
        )  # Adds current chunk net revenue to existing total


def build_final_summary(running_summary):
    # User-defined function to convert running totals into final DataFrame

    summary_records = []  # Stores only aggregated groups, not raw claims

    for key, metrics in running_summary.items():
        # items returns dictionary keys and their corresponding values

        territory, drug_code = key  # Unpacks composite key into two variables

        summary_records.append({
            "territory": territory,
            "drug_code": drug_code,
            **metrics  # Unpacks aggregated metric dictionary
        })  # Adds one consolidated group to summary list

    summary_df = pd.DataFrame(
        summary_records,
        columns=[
            "territory",
            "drug_code",
            "claim_count",
            "total_vials",
            "gross_sales_usd",
            "net_sales_usd"
        ]
    )  # Converts aggregated records into final DataFrame

    summary_df["gross_sales_usd"] = (
        summary_df["gross_sales_usd"].round(2)
    )  # Rounds consolidated gross revenue to two decimal places

    summary_df["net_sales_usd"] = (
        summary_df["net_sales_usd"].round(2)
    )  # Rounds consolidated net revenue to two decimal places

    summary_df = summary_df.sort_values(
        ["territory", "drug_code"]
    ).reset_index(drop=True)  # Sorts summary and resets sequential index

    return summary_df  # Returns consolidated summary DataFrame


def persist_summary(
    engine,
    summary_df,
    total_valid_rows
):  # User-defined function to load final summary into PostgreSQL

    with engine.begin() as conn:  # Starts atomic database transaction

        conn.exec_driver_sql(
            "TRUNCATE TABLE stg_claims_territory_summary"
        )  # Removes previous records to ensure idempotent loading

        if not summary_df.empty:  # Checks whether summary contains records

            summary_df.to_sql(
                "stg_claims_territory_summary",  # Target PostgreSQL table

                con=conn,  # Uses existing transactional connection

                if_exists="append",  # Inserts records into existing table

                index=False,  # Excludes DataFrame index

                method="multi"  # Inserts multiple records in one statement
            )

        result = conn.exec_driver_sql(
            """
            SELECT
                COUNT(*),
                COALESCE(SUM(claim_count), 0),
                COUNT(*) FILTER (
                    WHERE gross_sales_usd < net_sales_usd
                )
            FROM stg_claims_territory_summary
            """
        ).one()  # Retrieves database verification results as one row

        loaded_groups = int(result[0])  # Retrieves number of loaded summary groups

        loaded_claims = int(result[1])  # Retrieves total represented claim count

        invalid_sales = int(result[2])  # Retrieves number of inconsistent revenue groups

        if loaded_groups != len(summary_df):  # Verifies loaded summary row count

            raise RuntimeError("Summary row count mismatch")

        if loaded_claims != total_valid_rows:  # Verifies total valid claim count

            raise RuntimeError("Database claim count mismatch")

        if invalid_sales != 0:  # Ensures gross revenue is not less than net revenue

            raise RuntimeError("Revenue validation failed")

    logging.info(
        "Database summary rows loaded: %d",
        loaded_groups
    )  # Logs successfully committed summary row count

    logging.info(
        "Total claims represented in database: %d",
        loaded_claims
    )  # Logs total claims represented by summary records


# ============================================================
# PART E: RECONCILIATION AND PERFORMANCE REPORT
# ============================================================

def reconcile_records(
    total_source_rows,
    total_valid_rows,
    total_quarantined_rows,
    summary_df
):  # User-defined function for mathematical reconciliation

    accounted_rows = (
        total_valid_rows + total_quarantined_rows
    )  # Calculates total accounted source records

    aggregated_claims = int(
        summary_df["claim_count"].sum()
    )  # Calculates total claim count across aggregated groups

    if total_source_rows != accounted_rows:  # Checks source reconciliation

        raise RuntimeError(
            "Source record reconciliation failed"
        )  # Stops processing if any source records are unaccounted for

    if aggregated_claims != total_valid_rows:  # Checks aggregation reconciliation

        raise RuntimeError(
            "Aggregated claim count mismatch"
        )  # Stops processing if aggregation loses valid records

    if len(summary_df) > 20:  # Checks maximum 4 territories x 5 drugs

        raise RuntimeError(
            "Summary exceeds expected 20 groups"
        )

    if (
        summary_df["gross_sales_usd"]
        < summary_df["net_sales_usd"]
    ).any():  # Checks whether any group has inconsistent revenue

        raise RuntimeError(
            "Gross sales cannot be less than net sales"
        )

    logging.info(
        "Status: BALANCED | Total: %d | Valid: %d | Quarantined: %d",
        total_source_rows,
        total_valid_rows,
        total_quarantined_rows
    )  # Logs exact source record reconciliation

    logging.info(
        "Aggregation reconciliation: %d = %d",
        aggregated_claims,
        total_valid_rows
    )  # Logs exact aggregation reconciliation


def report_performance(start_time):
    # User-defined function to report execution time and memory usage

    elapsed_time = (
        time.perf_counter() - start_time
    )  # Calculates total elapsed execution time in seconds

    peak_memory = (
        tracemalloc.get_traced_memory()[1]
        / (1024 * 1024)
    )  # Retrieves peak traced memory in bytes and converts into MiB

    tracemalloc.stop()  # Stops Python memory allocation tracking

    logging.info(
        "Execution Time: %.2f seconds",
        elapsed_time
    )  # Logs execution duration with two decimal places

    logging.info(
        "Peak Memory Usage: %.2f MB",
        peak_memory
    )  # Logs maximum traced Python memory usage


# ============================================================
# MAIN FUNCTION: PIPELINE EXECUTION
# ============================================================

def main():  # Controls complete pipeline execution

    engine = None  # Initializes database engine reference

    try:

        (
            config,
            input_csv,
            quarantine_csv,
            sql_init_file,
            log_file,
            chunk_size,
            max_rebate_pct,
            valid_territories
        ) = load_configuration()  # Retrieves configuration values

        setup_logging(log_file)  # Initializes common logging

        logging.info("=" * 65)

        logging.info("SCRIPT: chunked_claims_processor.py")

        logging.info("STEP 1 | Configuration and logging initialized")

        if not input_csv.is_file():  # Checks source file availability

            raise FileNotFoundError(input_csv)

        engine = initialize_database(
            config,
            sql_init_file
        )  # Initializes database and target table

        logging.info("STEP 2 | Database connection and schema initialized")

        reset_quarantine_file(
            quarantine_csv
        )  # Removes previous quarantine output

        logging.info("STEP 3 | Quarantine output reset completed")

        tracemalloc.start()  # Starts memory monitoring

        start_time = time.perf_counter()  # Starts execution timer

        logging.info("STEP 4 | Memory monitoring and timer started")

        total_source_rows = 0       # Running source record count

        total_valid_rows = 0        # Running valid record count

        total_quarantined_rows = 0  # Running invalid record count

        running_summary = {}        # Stores aggregated group totals

        first_write = True          # Enables first CSV header

        expected_rows = 250000      # Expected source dataset size

        expected_chunks = (
            expected_rows + chunk_size - 1
        ) // chunk_size  # Calculates total number of chunks

        logging.info("STEP 5 | Chunked processing started")

        logging.info(
            "Chunk size: %d | Expected chunks: %d",
            chunk_size,
            expected_chunks
        )

        for chunk_index, chunk_df in stream_claims_chunks(
            input_csv,
            chunk_size
        ):  # Retrieves one chunk at a time

            total_chunk_rows = len(chunk_df)  # Counts current chunk rows

            valid_df, quarantine_df = clean_and_validate_chunk(
                chunk_df,
                max_rebate_pct,
                valid_territories
            )  # Cleans and separates valid and invalid records

            valid_count = len(valid_df)  # Counts valid records

            quarantine_count = len(quarantine_df)  # Counts invalid records

            first_write = append_quarantine(
                quarantine_df,
                quarantine_csv,
                first_write
            )  # Appends invalid records into quarantine CSV

            aggregate_chunk(
                valid_df,
                running_summary
            )  # Updates running group-wise aggregation

            total_source_rows += total_chunk_rows  # Updates source count

            total_valid_rows += valid_count  # Updates valid count

            total_quarantined_rows += quarantine_count  # Updates invalid count

            logging.info(
                "Chunk %d/%d | rows=%d | valid=%d | quarantined=%d",
                chunk_index,
                expected_chunks,
                total_chunk_rows,
                valid_count,
                quarantine_count
            )  # Logs individual chunk progress

            del chunk_df, valid_df, quarantine_df  # Releases processed references

        logging.info("STEP 6 | Chunked processing completed")

        logging.info("Total source records: %d", total_source_rows)

        logging.info("Total valid records: %d", total_valid_rows)

        logging.info("Total quarantined records: %d", total_quarantined_rows)

        if total_source_rows != expected_rows:  # Verifies source count

            raise RuntimeError(
                f"Expected {expected_rows} rows, "
                f"received {total_source_rows}"
            )

        if first_write:  # Checks whether no invalid records were found

            pd.DataFrame(columns=[
                "claim_id",
                "drug_code",
                "territory",
                "vials_qty",
                "unit_price_usd",
                "rebate_pct",
                "claim_date",
                "rejection_reason"
            ]).to_csv(
                quarantine_csv,
                index=False,
                encoding="utf-8"
            )  # Creates header-only quarantine CSV if necessary

        summary_df = build_final_summary(
            running_summary
        )  # Converts running dictionary into final DataFrame

        logging.info("STEP 7 | Final consolidated summary generated")

        logging.info("Total summary groups: %d", len(summary_df))

        logging.info(
            "Final Territory and Drug Summary:\n%s",
            summary_df.to_string(index=False)
        )  # Displays consolidated summary table

        logging.info("STEP 8 | Mathematical reconciliation started")

        reconcile_records(
            total_source_rows,
            total_valid_rows,
            total_quarantined_rows,
            summary_df
        )  # Verifies both reconciliation equations

        logging.info("Mathematical reconciliation completed successfully")

        logging.info("STEP 9 | Atomic database loading started")

        persist_summary(
            engine,
            summary_df,
            total_valid_rows
        )  # Atomically loads verified summary into PostgreSQL

        logging.info("Atomic database loading completed successfully")

        logging.info("STEP 10 | Performance report")

        report_performance(
            start_time
        )  # Calculates execution time and peak traced memory

        logging.info("Pipeline completed successfully")

        logging.info("=" * 65)

        return 0  # Returns successful execution status

    except Exception:  # Handles unexpected pipeline failures

        logging.exception("Pipeline execution failed")

        return 1  # Returns failure status

    finally:  # Executes regardless of success or failure

        if tracemalloc.is_tracing():  # Checks memory tracking status

            tracemalloc.stop()  # Stops memory monitoring

        if engine is not None:  # Checks database engine availability

            engine.dispose()  # Releases database resources

# ============================================================
# SCRIPT EXECUTION
# ============================================================

if __name__ == "__main__":  # Executes only when script is run directly

    sys.exit(main())  # Calls main function and returns execution status