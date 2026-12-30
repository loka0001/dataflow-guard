import hashlib
import json
import os
import sqlite3
import time
from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime, timezone

import pandas as pd

from dataflow_guard.contracts import DataContract
from dataflow_guard.validator import (
    DataFrameValidator,
    ValidationSummary,
    parse_boolean,
)


def _to_sql(value, data_type: str):
    """Convert one validated cell to the plain Python type SQLite should store."""
    if pd.isna(value):
        return None
    if data_type == "int":
        # int() first keeps large integers exact; float text such as "3.0" falls back.
        try:
            return int(value)
        except ValueError:
            return int(float(value))
    if data_type == "float":
        return float(value)
    if data_type == "bool":
        return int(parse_boolean(value))
    return str(value)


class GuardedPipeline:
    def __init__(self, contract: DataContract, db_path: str):
        self.contract = contract
        self.db_path = db_path
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self.validator = DataFrameValidator(contract)
        self._init_database()

    @contextmanager
    def _connection(self) -> Generator[sqlite3.Connection, None, None]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            yield conn
        finally:
            conn.close()

    def _init_database(self):
        """Initializes destination target table and quarantine/audit infrastructure."""
        # Map contract types to SQLite column types
        type_map = {
            "int": "INTEGER",
            "float": "REAL",
            "str": "TEXT",
            "datetime": "TEXT",
            "bool": "INTEGER"
        }

        col_defs = []
        for col in self.contract.columns:
            sql_type = type_map.get(col.data_type, "TEXT")
            null_clause = "NOT NULL" if not col.nullable else ""
            col_defs.append(f'"{col.name}" {sql_type} {null_clause}'.strip())

        quoted_keys = ", ".join(f'"{pk}"' for pk in self.contract.primary_key)
        pk_clause = f"PRIMARY KEY ({quoted_keys})"
        col_defs.append(pk_clause)

        target_sql = f"""
        CREATE TABLE IF NOT EXISTS "{self.contract.name}" (
            {', '.join(col_defs)}
        );
        """

        quarantine_sql = """
        CREATE TABLE IF NOT EXISTS dataflow_quarantine (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            table_name TEXT NOT NULL,
            primary_key_val TEXT,
            reasons TEXT NOT NULL,
            raw_payload TEXT NOT NULL,
            quarantined_at TEXT NOT NULL,
            row_hash TEXT
        );
        """

        audit_sql = """
        CREATE TABLE IF NOT EXISTS dataflow_audit_log (
            run_id INTEGER PRIMARY KEY AUTOINCREMENT,
            table_name TEXT NOT NULL,
            total_rows INTEGER,
            valid_rows INTEGER,
            quarantined_rows INTEGER,
            quarantine_rate REAL,
            duration_seconds REAL,
            status TEXT NOT NULL,
            completed_at TEXT NOT NULL
        );
        """

        with self._connection() as conn:
            cursor = conn.cursor()
            cursor.execute(target_sql)
            cursor.execute(quarantine_sql)
            columns = [r[1] for r in cursor.execute("PRAGMA table_info(dataflow_quarantine)")]
            if "row_hash" not in columns:  # database created by version 1.0
                cursor.execute("ALTER TABLE dataflow_quarantine ADD COLUMN row_hash TEXT")
            cursor.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS dataflow_quarantine_row ON dataflow_quarantine (row_hash)"
            )
            cursor.execute(audit_sql)
            conn.commit()

    def ingest_batch(
        self,
        data_source: str | pd.DataFrame
    ) -> tuple[pd.DataFrame, pd.DataFrame, ValidationSummary]:
        start_time = time.time()

        if isinstance(data_source, str):
            if data_source.endswith(".csv"):
                # Read text as written: type inference would turn the id "007" into 7.
                df = pd.read_csv(data_source, dtype=str)
            elif data_source.endswith(".json"):
                df = pd.read_json(data_source, dtype=False, convert_dates=False)
            else:
                raise ValueError(f"Unsupported file format: {data_source}")
        elif isinstance(data_source, pd.DataFrame):
            df = data_source.copy()
        else:
            raise TypeError(f"data_source must be str path or DataFrame, got {type(data_source)}")

        # Run Validation
        clean_df, quarantine_df, summary = self.validator.validate(df)

        with self._connection() as conn:
            cursor = conn.cursor()

            # 1. Idempotent Upsert for Clean Rows
            if len(clean_df) > 0:
                cols = [c.name for c in self.contract.columns]
                pk_set = set(self.contract.primary_key)
                update_cols = [c for c in cols if c not in pk_set]
                quoted_keys = ", ".join(f'"{pk}"' for pk in self.contract.primary_key)

                placeholders = ", ".join(["?"] * len(cols))
                col_names_quoted = ", ".join([f'"{c}"' for c in cols])
                
                if update_cols:
                    update_clause = ", ".join([f'"{c}" = excluded."{c}"' for c in update_cols])
                    upsert_sql = f"""
                    INSERT INTO "{self.contract.name}" ({col_names_quoted})
                    VALUES ({placeholders})
                    ON CONFLICT({quoted_keys})
                    DO UPDATE SET {update_clause};
                    """
                else:
                    upsert_sql = f"""
                    INSERT OR IGNORE INTO "{self.contract.name}" ({col_names_quoted})
                    VALUES ({placeholders});
                    """

                rows_to_insert = [
                    tuple(_to_sql(row[c.name], c.data_type) for c in self.contract.columns)
                    for _, row in clean_df.iterrows()
                ]
                cursor.executemany(upsert_sql, rows_to_insert)

            # 2. Insert Quarantine Rows
            if len(quarantine_df) > 0:
                q_sql = """
                INSERT OR IGNORE INTO dataflow_quarantine (
                    table_name, primary_key_val, reasons, raw_payload, quarantined_at, row_hash
                ) VALUES (?, ?, ?, ?, ?, ?);
                """
                now_str = datetime.now(timezone.utc).isoformat()
                q_rows = []
                for _, qrow in quarantine_df.iterrows():
                    reasons = qrow.get("_quarantine_reasons", "Unknown validation failure")
                    # Construct pk representation
                    pk_val = "-".join([str(qrow.get(pk, "null")) for pk in self.contract.primary_key])
                    raw_dict = qrow.drop(labels=["_quarantine_reasons"], errors="ignore").to_dict()
                    payload = json.dumps(raw_dict, default=str, sort_keys=True)
                    # Re-running a batch must not record the same bad row twice.
                    row_hash = hashlib.sha256(
                        f"{self.contract.name}\0{payload}\0{reasons}".encode()
                    ).hexdigest()
                    q_rows.append((self.contract.name, pk_val, str(reasons), payload, now_str, row_hash))
                cursor.executemany(q_sql, q_rows)

            # 3. Insert Audit Run Log
            duration = time.time() - start_time
            status = "PASSED" if summary.is_valid else "ALERT_QUARANTINE_EXCEEDED"
            audit_sql = """
            INSERT INTO dataflow_audit_log (
                table_name, total_rows, valid_rows, quarantined_rows,
                quarantine_rate, duration_seconds, status, completed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, datetime('now'));
            """
            cursor.execute(audit_sql, (
                self.contract.name,
                summary.total_rows,
                summary.valid_rows,
                summary.quarantined_rows,
                summary.quarantine_rate,
                round(duration, 3),
                status
            ))
            conn.commit()

        return clean_df, quarantine_df, summary

    def count_clean_records(self) -> int:
        with self._connection() as conn:
            cursor = conn.cursor()
            cursor.execute(f'SELECT COUNT(*) FROM "{self.contract.name}"')
            return cursor.fetchone()[0]

    def count_quarantine_records(self) -> int:
        with self._connection() as conn:
            cursor = conn.cursor()
            cursor.execute('SELECT COUNT(*) FROM dataflow_quarantine WHERE table_name = ?', (self.contract.name,))
            return cursor.fetchone()[0]
