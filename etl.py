import pandas as pd
import sqlite3
import csv
import logging
import argparse
from pathlib import Path
from datetime import datetime

from transform import *
from validate import *
from report import *

logging.basicConfig(
    filename="pipeline.log",
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)


# --------------------------------------------------
# Detect CSV delimiter
# --------------------------------------------------

def detect_delimiter(path):
    with open(path, "r", encoding="utf-8-sig") as f:
        sample = f.read(2048)

    return csv.Sniffer().sniff(sample).delimiter


# --------------------------------------------------
# Create database schema
# --------------------------------------------------

def create_tables(conn):
    c = conn.cursor()

    c.execute("""
    CREATE TABLE IF NOT EXISTS staging_records(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source_file TEXT,
        row_number INTEGER,
        raw_data TEXT,
        ingested_at TIMESTAMP
    )
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS clean_records(
        patient_id TEXT,
        visit_date TEXT,
        age INTEGER,
        gender TEXT,
        bp_classification TEXT,
        pipeline_run_id INTEGER,
        UNIQUE(patient_id, visit_date)
    )
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS flagged_records(
        patient_id TEXT,
        visit_date TEXT,
        flag_reason TEXT,
        field_name TEXT,
        original_value TEXT,
        pipeline_run_id INTEGER
    )
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS audit_log(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        patient_id TEXT,
        field_name TEXT,
        transform_rule TEXT,
        original_value TEXT,
        new_value TEXT,
        applied_at TIMESTAMP
    )
    """)

    c.execute("""
    CREATE TABLE IF NOT EXISTS pipeline_runs(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        source_path TEXT,
        started_at TIMESTAMP,
        completed_at TIMESTAMP,
        rows_ingested INTEGER,
        rows_clean INTEGER,
        rows_flagged INTEGER,
        quality_score REAL
    )
    """)

    conn.commit()


# --------------------------------------------------
# Process single CSV
# --------------------------------------------------

def run_pipeline(input_file, db="phc.db"):

    print(f"\nProcessing: {input_file}")

    try:
        delimiter = detect_delimiter(input_file)

        df = pd.read_csv(
            input_file,
            delimiter=delimiter,
            encoding="utf-8-sig",
            on_bad_lines="skip"
        )

    except pd.errors.EmptyDataError:
        print(f"WARNING: Empty file skipped -> {input_file}")
        return

    total_rows = len(df)

    if total_rows == 0:
        print(f"WARNING: Empty file skipped -> {input_file}")
        return

    # ----------------------------------------------
    # Transformations
    # ----------------------------------------------

    df = standardize_columns(df)

    original_gender = None

    if "gender" in df.columns:
        original_gender = df["gender"].copy()

    df = strip_strings(df)

    if "visit_date" in df.columns:
        df["visit_date"] = df["visit_date"].apply(parse_date)

    if "gender" in df.columns:
        df["gender"] = df["gender"].apply(normalize_gender)

    df = remove_exact_duplicates(df)

    # ----------------------------------------------
    # Database setup
    # ----------------------------------------------

    conn = sqlite3.connect(db)
    create_tables(conn)

    cur = conn.cursor()

    started = datetime.now()

    cur.execute(
        """
        INSERT INTO pipeline_runs(
            source_path,
            started_at,
            rows_ingested,
            rows_clean,
            rows_flagged,
            quality_score
        )
        VALUES(?,?,?,?,?,?)
        """,
        (
            input_file,
            started,
            total_rows,
            0,
            0,
            0
        )
    )

    run_id = cur.lastrowid

    # ----------------------------------------------
    # Audit log
    # ----------------------------------------------

    if original_gender is not None:

        for idx in df.index:

            old_value = str(original_gender.iloc[idx])
            new_value = str(df.iloc[idx]["gender"])

            if old_value != new_value:

                cur.execute(
                    """
                    INSERT INTO audit_log(
                        patient_id,
                        field_name,
                        transform_rule,
                        original_value,
                        new_value,
                        applied_at
                    )
                    VALUES(?,?,?,?,?,?)
                    """,
                    (
                        None,
                        "gender",
                        "normalize_gender",
                        old_value,
                        new_value,
                        datetime.now()
                    )
                )


    # ----------------------------------------------
    # Validation
    # ----------------------------------------------

    mandatory_fields = [
        "patient_id",
        "visit_date",
        "age"
    ]

    if "visit_id" in df.columns and "patient_id" not in df.columns:
        df["patient_id"] = df["visit_id"]

    # Clinical validation rules from PRD

    validation_rules = {
        "age": (0, 120),
        "systolic_bp": (70, 220),
        "diastolic_bp": (40, 130),
        "heart_rate": (30, 200),
        "temperature_c": (34, 42),
        "spo2_pct": (70, 100),
        "bmi": (10, 70)
    }

    # Additional PHC data-quality fields

    quality_fields = [
        "abha_id",
        "icd10_code",
        "doctor_nmc_id",
        "phc_code"
    ]

    flagged = []
    clean_rows = 0

    for idx, row in df.iterrows():

        cur.execute(
            """
            INSERT INTO staging_records(
                source_file,
                row_number,
                raw_data,
                ingested_at
            )
            VALUES(?,?,?,?)
            """,
            (
                input_file,
                idx + 1,
                row.to_json(),
                datetime.now()
            )
        )

        issues = []

        # ------------------------------------------
        # Mandatory fields
        # ------------------------------------------

        for field in mandatory_fields:

            if field in row.index:

                if pd.isna(row[field]):

                    issues.append(
                        (field, "MISSING_REQUIRED")
                    )

        # ------------------------------------------
        # Clinical range checks
        # ------------------------------------------

        for field, (low, high) in validation_rules.items():

            if field in row.index and not pd.isna(row[field]):

                try:

                    value = float(row[field])

                    if value < low or value > high:

                        issues.append(
                            (field, "INVALID_RANGE")
                        )

                except:

                    issues.append(
                        (field, "INVALID_VALUE")
                    )

        # ------------------------------------------
        # Missing PHC quality fields
        # ------------------------------------------
        for field in quality_fields:

            if field in row.index:

                if (
                    pd.isna(row[field])
                    or str(row[field]).strip() == ""
                ):

                    logging.warning(
                        f"{field} missing for patient "
                        f"{row.get('patient_id')}"
                    )

       # ------------------------------------------
        # ABHA validation
        # ------------------------------------------

        if (
            "abha_id" in row.index
            and pd.notna(row["abha_id"])
        ):

            abha = str(row["abha_id"]).strip()

            # Handle Excel-style values like:
            # 91234567890141.0
            if abha.endswith(".0"):
                abha = abha[:-2]

            digits_only = "".join(
                ch for ch in abha
                if ch.isdigit()
            )

            # Only validate if value exists
            if digits_only:

                if len(digits_only) < 12:
                   logging.warning(
                        f"Invalid ABHA format: {abha}"
                    )

    # ------------------------------------------
    # Store flagged rows
    # ------------------------------------------

        if issues:

            for field, reason in issues:

                flagged.append(
                    (
                        row.get("patient_id"),
                        row.get("visit_date"),
                        reason,
                        field,
                        str(row.get(field)),
                        run_id
                    )
                )

        else:

            clean_rows += 1

            bp = None

            if (
                "systolic_bp" in row.index
                and "diastolic_bp" in row.index
                and pd.notna(row["systolic_bp"])
                and pd.notna(row["diastolic_bp"])
            ):

                bp = bp_classification(
                    row["systolic_bp"],
                    row["diastolic_bp"]
                )

            cur.execute(
                """
                INSERT OR IGNORE INTO clean_records(
                    patient_id,
                    visit_date,
                    age,
                    gender,
                    bp_classification,
                    pipeline_run_id
                )
                VALUES(?,?,?,?,?,?)
                """,
                (
                    row.get("patient_id"),
                    row.get("visit_date"),
                    row.get("age"),
                    row.get("gender"),
                    bp,
                    run_id
                )
            )



    # ----------------------------------------------
    # Store flagged rows
    # ----------------------------------------------

    if flagged:

        cur.executemany(
            """
            INSERT INTO flagged_records
            VALUES(?,?,?,?,?,?)
            """,
            flagged
        )

    quality_score = round(
        (clean_rows / max(total_rows, 1)) * 100,
        2
    )

    completed = datetime.now()

    cur.execute(
        """
        UPDATE pipeline_runs
        SET
            completed_at=?,
            rows_clean=?,
            rows_flagged=?,
            quality_score=?
        WHERE id=?
        """,
        (
            completed,
            clean_rows,
            len(flagged),
            quality_score,
            run_id
        )
    )

    conn.commit()
    conn.close()

    # ----------------------------------------------
    # Quality Report CSV
    # ----------------------------------------------

    report_name = report_filename()

    pd.DataFrame(
        flagged,
        columns=[
            "patient_id",
            "visit_date",
            "flag_reason",
            "field_name",
            "original_value",
            "pipeline_run_id"
        ]
    ).to_csv(
        report_name,
        index=False
    )

    # ----------------------------------------------
    # Null Rates
    # ----------------------------------------------

    null_rates = (
        (df.isnull().sum() / len(df)) * 100
    ).round(2)

    # ----------------------------------------------
    # Console Summary
    # ----------------------------------------------

    print("\n========== PIPELINE SUMMARY ==========")
    print(f"Total Rows      : {total_rows}")
    print(f"Clean Rows      : {clean_rows}")
    print(f"Flagged Rows    : {len(flagged)}")
    print(f"Quality Score   : {quality_score}%")

    if flagged:

        report_df = pd.DataFrame(
            flagged,
            columns=[
                "patient_id",
                "visit_date",
                "flag_reason",
                "field_name",
                "original_value",
                "pipeline_run_id"
            ]
        )

        print("\nFlag Breakdown")
        print(
            report_df["flag_reason"]
            .value_counts()
        )

    print("\nColumn Null Rates (%)")
    print(null_rates)

    print(f"\nReport Generated: {report_name}")


# --------------------------------------------------
# Main
# --------------------------------------------------

if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--input",
        required=True
    )

    parser.add_argument(
        "--db",
        default="phc.db"
    )

    args = parser.parse_args()

    input_path = Path(args.input)

    if input_path.is_dir():

        for csv_file in input_path.glob("*.csv"):

            run_pipeline(
                str(csv_file),
                args.db
            )

    else:

        run_pipeline(
            str(input_path),
            args.db
        )
