"""
PyQt5 SQL Server → Snowflake Migrator (with .env + logging, size-based chunking, optional analysis, multiple upload methods)
- Loads optional settings from a .env file; missing keys leave fields blank
- SQL Server: Windows Authentication, shows status icon (✅/❌)
- Snowflake: SSO via external browser OR username/password (checkbox to choose), shows status icon (✅/❌)
- Uppercases DB/SCHEMA/TABLE for unquoted identifiers
- No DB/SCHEMA creation; assumes they exist; optionally creates TABLE
- Supports chunking by row count OR by data size (MB)
- Multiple upload methods: Pandas write_pandas, CSV COPY INTO, Parquet COPY INTO
- Optional "Analyze Source" button to estimate rows/size (warns for custom queries)
- No automatic COUNT(*) during sync - starts immediately
- Writes detailed logs per run into ./logs/run_YYYYmmDD_HHMMSS.log
- App does not auto-close on exceptions; they're logged and shown in a dialog
- Config Tab: Vertically split with connections on top and maximized log output on bottom.
- Custom Query box maximizes when active, minimizing the table selector.

Requires: PyQt5, pyodbc, snowflake-connector-python, python-dotenv, pandas, pyarrow (for parquet)
"""

import csv
import gzip
import logging
import os
import re
import sys
import tempfile
import time
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Optional

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pyodbc
import snowflake.connector as sf
from dotenv import load_dotenv
from PyQt5 import QtCore, QtWidgets
from PyQt5.QtCore import QUrl
from PyQt5.QtGui import QDesktopServices, QIcon
from PyQt5.QtWidgets import (
    QApplication,
    QButtonGroup,
    QCheckBox,
    QComboBox,
    QDoubleSpinBox,
    QGridLayout,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListWidget,
    QMainWindow,
    QMessageBox,
    QPlainTextEdit,
    QProgressBar,
    QPushButton,
    QRadioButton,
    QSpinBox,
    QTabWidget,
    QVBoxLayout,
    QWidget,
)
from snowflake.connector.pandas_tools import write_pandas


def install_excepthook(log: logging.Logger):
    def handle_exception(exctype, value, tb):
        log.exception("Unhandled exception:", exc_info=(exctype, value, tb))
        QtWidgets.QMessageBox.critical(
            None,
            "Unexpected error",
            f"{exctype.__name__}: {value}\nA log file has been saved.",
        )

    sys.excepthook = handle_exception


class WorkerSignals(QtCore.QObject):
    progress = QtCore.pyqtSignal(int, str)
    finished = QtCore.pyqtSignal()
    error = QtCore.pyqtSignal(str)


class SyncWorker(QtCore.QRunnable):
    def __init__(
        self,
        mssql_conn_str: str,
        sf_params: dict,
        source_schema: str,
        source_table: str,
        target_db: str,
        target_schema: str,
        target_table: str,
        chunk_mode: str,  # 'rows' or 'size'
        chunk_value: int,  # rows count or MB size
        upload_method: str,  # 'pandas', 'csv', 'parquet'
        create_table: bool,
        truncate_before: bool,
        log_path: str,
        custom_query: Optional[str] = None,
    ):
        super().__init__()
        self.signals = WorkerSignals()
        self.mssql_conn_str = mssql_conn_str
        self.sf_params = sf_params
        self.source_schema = source_schema
        self.source_table = source_table
        self.target_db = target_db.upper()
        self.target_schema = target_schema.upper()
        self.target_table = target_table.upper()
        self.chunk_mode = chunk_mode
        self.chunk_value = chunk_value
        self.upload_method = upload_method
        self.create_table = create_table
        self.truncate_before = truncate_before
        self.log = logging.getLogger("migrator")
        self.log_path = log_path
        self.custom_query = custom_query

    def _emit(self, pct: int, msg: str):
        self.log.info(msg)
        self.signals.progress.emit(pct, msg)

    def _estimate_row_size(self, row) -> int:
        """Estimate the size of a row in bytes"""
        size = 0
        for value in row:
            if value is None:
                size += 1  # Minimal size for NULL
            elif isinstance(value, (int, float)):
                size += 8
            elif isinstance(value, bool):
                size += 1
            elif isinstance(value, str):
                size += len(value.encode("utf-8"))
            elif isinstance(value, bytes):
                size += len(value)
            else:
                size += len(str(value).encode("utf-8"))
        return size

    def _map_sqlserver_to_snowflake_type(
        self,
        data_type: str,
        numeric_precision: Optional[int],
        numeric_scale: Optional[int],
    ) -> str:
        dt = data_type.lower()
        if dt in ("int", "smallint", "tinyint", "bigint"):
            return "NUMBER(38,0)"
        if dt == "bit":
            return "BOOLEAN"
        if dt in ("decimal", "numeric"):
            p = numeric_precision or 38
            s = numeric_scale or 0
            p = min(max(p, 1), 38)
            s = min(max(s, 0), 37)
            if s > p:
                s = min(s, 37)
                p = min(max(p, s + 1), 38)
            return f"NUMBER({p},{s})"
        if dt in ("float", "real"):
            return "FLOAT"
        if dt == "date":
            return "DATE"
        if dt in ("datetime", "datetime2", "smalldatetime", "datetimeoffset", "time"):
            return "TIMESTAMP_NTZ"
        if dt == "uniqueidentifier":
            return "TEXT"
        return "TEXT"

    def _ensure_target_table(self, sf_cnx, mssql_cnx):
        cur = sf_cnx.cursor()
        self.log.info(
            f"Using target {self.target_db}.{self.target_schema}.{self.target_table}"
        )
        cur.execute(f"USE DATABASE {self.target_db}")
        cur.execute(f"USE SCHEMA {self.target_schema}")

        cur.execute(
            f"""
            SELECT COUNT(*)
            FROM {self.target_db}.INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
            """,
            (self.target_schema, self.target_table),
        )
        exists = cur.fetchone()[0] > 0
        self.log.info(f"Target table exists: {exists}")

        if exists and self.truncate_before:
            try:
                self.log.info("Truncating target table…")
                cur.execute(
                    f"TRUNCATE TABLE {self.target_db}.{self.target_schema}.{self.target_table}"
                )
            except Exception as e:
                self.log.warning(f"TRUNCATE failed ({e}); falling back to DELETE")
                cur.execute(
                    f"DELETE FROM {self.target_db}.{self.target_schema}.{self.target_table}"
                )
            return

        if exists:
            return
        if not self.create_table:
            raise RuntimeError(
                "Target table does not exist and 'Create table if missing' is unchecked."
            )

        self.log.info("Creating target table from source schema…")
        mcur = mssql_cnx.cursor()

        if self.custom_query:
            self.log.info("Inferring schema from custom query result…")
            test_query = f"SELECT TOP 1 * FROM ({self.custom_query}) AS subquery"
            mcur.execute(test_query)
            columns_info = [(desc[0], desc[1]) for desc in mcur.description]
            mcur.fetchall()

            column_defs = []
            for col_name, col_type in columns_info:
                # Basic type mapping based on Python type returned by pyodbc/driver
                if col_type in (int,):
                    sftype = "NUMBER(38,0)"
                elif col_type in (float,):
                    sftype = "FLOAT"
                elif col_type in (str,):
                    sftype = "TEXT"
                elif col_type in (bool,):
                    sftype = "BOOLEAN"
                elif col_type in (datetime,):
                    sftype = "TIMESTAMP_NTZ"
                elif col_type in (date,):
                    sftype = "DATE"
                else:
                    sftype = "TEXT"

                safe_name = re.sub(r"[^A-Za-z0-9_]", "_", col_name).upper()
                column_defs.append(f'"{safe_name}" {sftype}')
        else:
            mcur.execute(
                """
                SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE
                FROM INFORMATION_SCHEMA.COLUMNS
                WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?
                ORDER BY ORDINAL_POSITION
                """,
                (self.source_schema, self.source_table),
            )
            cols = mcur.fetchall()
            if not cols:
                raise RuntimeError("Could not read source table columns.")
            column_defs = []
            for name, dt, p, s in cols:
                sftype = self._map_sqlserver_to_snowflake_type(dt, p, s)
                safe_name = re.sub(r"[^A-Za-z0-9_]", "_", name).upper()
                column_defs.append(f'"{safe_name}" {sftype}')

        create_sql = (
            f"CREATE TABLE {self.target_db}.{self.target_schema}.{self.target_table} ("
            + ", ".join(column_defs)
            + ")"
        )
        self.log.info("CREATE TABLE SQL: %s", create_sql)
        cur.execute(create_sql)

    def run(self):
        start_time = time.perf_counter()
        temp_dir = Path(tempfile.gettempdir())
        chunk_index = 0

        try:
            self._emit(0, "Connecting to SQL Server…")
            mssql_cnx = pyodbc.connect(self.mssql_conn_str, autocommit=True)
            self._emit(5, "Connecting to Snowflake…")
            sf_cnx = sf.connect(**self.sf_params)

            self._emit(10, "Preparing target table…")
            self._ensure_target_table(sf_cnx, mssql_cnx)

            if self.custom_query:
                query = self.custom_query
                self.log.info("Using custom query: %s", query)
            else:
                query = f"SELECT * FROM [{self.source_schema}].[{self.source_table}]"
                self.log.info("Source query: %s", query)

            # Route to appropriate upload method
            if self.upload_method == "pandas":
                self._run_pandas_upload(mssql_cnx, sf_cnx, query)
            elif self.upload_method == "csv":
                self._run_csv_upload(mssql_cnx, sf_cnx, query, temp_dir)
            elif self.upload_method == "parquet":
                self._run_parquet_upload(mssql_cnx, sf_cnx, query, temp_dir)
            else:
                raise ValueError(f"Unknown upload method: {self.upload_method}")

            self.signals.finished.emit()

        except Exception as e:
            self.log.exception("Sync error: %s", e)
            self.signals.error.emit(str(e))

        finally:
            end_time = time.perf_counter()
            elapsed_time = end_time - start_time
            self._emit(100, f"Elapsed time: {elapsed_time:.2f} seconds.")

            try:
                for temp_file in temp_dir.glob(
                    f"snowflake_stage_{os.getpid()}_chunk_*"
                ):
                    os.remove(temp_file)
            except Exception:
                pass

            try:
                mssql_cnx.close()
            except Exception:
                pass
            try:
                sf_cnx.close()
            except Exception:
                pass

    def _run_pandas_upload(self, mssql_cnx, sf_cnx, query):
        """Upload using Pandas write_pandas method"""
        self.log.info("Using Pandas write_pandas upload method")
        self._emit(15, "Starting Pandas chunked upload…")

        total_rows = 0
        chunk_index = 0

        # Determine chunksize based on mode
        if self.chunk_mode == "rows":
            chunksize = self.chunk_value
        else:
            # For size-based, use a reasonable default and let pandas handle it
            chunksize = 10000
            self.log.warning(
                "Size-based chunking not directly supported in Pandas mode, using 10000 rows per chunk"
            )

        for chunk in pd.read_sql(query, mssql_cnx, chunksize=chunksize):
            chunk_index += 1
            self.log.info("Chunk %s read: %s rows", chunk_index, len(chunk))

            if chunk.empty:
                self._emit(80, f"Chunk {chunk_index} empty — skipping")
                continue

            # Clean column names
            chunk.columns = [
                re.sub(r"[^A-Za-z0-9_]", "_", c).upper() for c in chunk.columns
            ]
            # 💡 REVISED FIX: Convert datetime columns to a strict, timezone-naive string format (e.g., ISO 8601 without Z)
            for col in chunk.select_dtypes(include=["datetime", "datetime64"]).columns:
                # 1. De-localize if timezone is present
                if chunk[col].dt.tz is not None:
                    # Convert to UTC first, then remove timezone info
                    chunk[col] = chunk[col].dt.tz_convert("UTC").dt.tz_localize(None)

                # 2. Convert to a string format that precisely matches TIMESTAMP_NTZ standard
                # This bypasses any ambiguity in Pandas/NumPy DType for the final write.
                chunk[col] = chunk[col].dt.strftime("%Y-%m-%d %H:%M:%S.%f")
                # Note: 'write_pandas' can handle string columns

            success, nchunks, nrows, _ = write_pandas(
                conn=sf_cnx,
                df=chunk,
                table_name=self.target_table,
                database=self.target_db,
                schema=self.target_schema,
                quote_identifiers=False,
            )

            self.log.info(
                "write_pandas -> success=%s, nchunks=%s, nrows=%s",
                success,
                nchunks,
                nrows,
            )

            if not success:
                raise RuntimeError(f"write_pandas failed on chunk {chunk_index}")

            total_rows += nrows
            pct = min(95, 15 + min(80, chunk_index * 5))
            self._emit(
                pct,
                f"Chunk {chunk_index}: {len(chunk)} rows (total: {total_rows} rows)",
            )

        if total_rows == 0:
            self._emit(100, "Done. No rows copied.")
        else:
            self._emit(100, f"Done. Total rows copied: {total_rows}")

    def _run_parquet_upload(self, mssql_cnx, sf_cnx, query, temp_dir):
        """
        Upload using PyArrow and COPY INTO, bypassing Pandas DataFrames.
        Fixes: Handles Decimal and converts DATETIME to ISO 8601 strings for TIMESTAMP_NTZ.
        """
        self.log.info(
            "Using PyArrow direct write for Parquet COPY INTO upload method (no Pandas DataFrame)"
        )

        mcur = mssql_cnx.cursor()
        mcur.execute(query)

        # 1. Infer PyArrow Schema from the pyodbc cursor description
        sf_column_names = [
            re.sub(r"[^A-Za-z0-9_]", "_", desc[0]).upper() for desc in mcur.description
        ]

        pyarrow_fields = []
        datetime_field_indices = set()  # Store ALL datetime column indices

        for i, desc in enumerate(mcur.description):
            col_name = sf_column_names[i]
            py_type = desc[1]
            pa_type = pa.string()  # Default

            # --- Type Mapping Logic ---
            if py_type in (Decimal,):
                # Decimal Fix: Map to decimal128 with cursor-provided precision/scale
                precision = desc[4] if desc[4] is not None else 38
                scale = desc[5] if desc[5] is not None else 9
                pa_type = pa.decimal128(precision=precision, scale=scale)
            elif py_type in (int,):
                pa_type = pa.int64()
            elif py_type in (float,):
                pa_type = pa.float64()
            elif py_type in (datetime,):
                # DATETIME FIX: Change PyArrow target type to string.
                # Snowflake will parse the string into TIMESTAMP_NTZ reliably.
                pa_type = pa.string()
                datetime_field_indices.add(i)  # Store index for value conversion
            elif py_type in (date,):
                pa_type = pa.date32()
            elif py_type in (bool,):
                pa_type = pa.bool_()

            pyarrow_fields.append(pa.field(col_name, pa_type, nullable=True))

        pa_schema = pa.schema(pyarrow_fields)
        self.log.info(f"Inferred PyArrow Schema: {pa_schema}")
        self.log.info(f"Datetime column indices: {datetime_field_indices}")

        # Log chunking strategy
        if self.chunk_mode == "rows":
            self.log.info(f"Chunking by rows: {self.chunk_value} rows per chunk")
            self._emit(
                15, f"Starting Parquet chunked upload (by rows: {self.chunk_value})…"
            )
        else:
            self.log.info(f"Chunking by size: {self.chunk_value} MB per chunk")
            self._emit(
                15, f"Starting Parquet chunked upload (by size: {self.chunk_value} MB)…"
            )

        total_rows = 0
        chunk_index = 0
        current_chunk_rows = []
        current_chunk_size = 0
        target_chunk_size_bytes = (
            self.chunk_value * 1024 * 1024 if self.chunk_mode == "size" else None
        )

        while True:
            if self.chunk_mode == "rows":
                # Fetch by row count
                rows = mcur.fetchmany(self.chunk_value)
                if not rows:
                    break
                chunk_rows_to_process = rows

            else:
                # Fetch by size - accumulate rows until size threshold
                fetched_any = False
                while current_chunk_size < target_chunk_size_bytes or not fetched_any:
                    rows = mcur.fetchmany(1000)
                    if not rows:
                        break
                    fetched_any = True

                    for row in rows:
                        row_size = self._estimate_row_size(row)
                        current_chunk_rows.append(row)
                        current_chunk_size += row_size

                        if current_chunk_size >= target_chunk_size_bytes:
                            break

                    if not rows:
                        break

                # Check if we have any rows to process (either EOF or size reached)
                if not current_chunk_rows:
                    break

                chunk_rows_to_process = current_chunk_rows

                # Reset for next chunk
                current_chunk_rows = []
                current_chunk_size = 0

            chunk_index += 1
            num_rows = len(chunk_rows_to_process)

            # 3. Create PyArrow Table from raw Python records
            try:
                # Transpose rows: [(c1, c2), (c1, c2)] -> cols: [[c1, c1], [c2, c2]]
                columns = [[] for _ in range(len(sf_column_names))]

                for row in chunk_rows_to_process:
                    for i, value in enumerate(row):
                        # Convert datetime values to ISO 8601 strings
                        if i in datetime_field_indices and isinstance(value, datetime):
                            # Ensure timezone-naive
                            if value.tzinfo is not None:
                                value = value.replace(tzinfo=None)

                            # Convert to string with millisecond precision
                            value = value.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

                        columns[i].append(value)

                # Create arrays from transposed columns
                pa_arrays = []
                for i, col in enumerate(columns):
                    target_type = pa_schema.field(i).type
                    # Use standard pa.array conversion for all types
                    pa_array = pa.array(col, type=target_type)
                    pa_arrays.append(pa_array)

                chunk_table = pa.Table.from_arrays(pa_arrays, schema=pa_schema)

            except Exception as e:
                self.log.error(
                    f"Error converting chunk {chunk_index} to PyArrow Table: {e}"
                )
                raise RuntimeError(
                    f"Data type conversion error in chunk {chunk_index}: {e}"
                )

            temp_parquet_file = (
                temp_dir / f"snowflake_stage_{os.getpid()}_chunk_{chunk_index}.parquet"
            )

            try:
                # 4. Write to Parquet file using ParquetWriter
                with pq.ParquetWriter(
                    temp_parquet_file, chunk_table.schema, compression="snappy"
                ) as writer:
                    writer.write_table(chunk_table)

                chunk_file_size_mb = temp_parquet_file.stat().st_size / (1024 * 1024)

                # Calculate estimated uncompressed size for size-based chunking
                if self.chunk_mode == "size":
                    estimated_chunk_size_bytes = sum(
                        self._estimate_row_size(row) for row in chunk_rows_to_process
                    )
                    estimated_chunk_size_mb = estimated_chunk_size_bytes / (1024 * 1024)

                # 5. Upload to Snowflake stage
                put_sql = f"PUT 'file://{temp_parquet_file.as_posix()}' @~/{self.target_table.lower()}_staging OVERWRITE=TRUE"
                self.log.info(f"Uploading chunk {chunk_index}: {put_sql}")
                sf_cnx.cursor().execute(put_sql)

                # 6. Load into table with MATCH_BY_COLUMN_NAME
                copy_sql = f"""
                    COPY INTO {self.target_db}.{self.target_schema}.{self.target_table}
                    FROM @~/{self.target_table.lower()}_staging/{temp_parquet_file.name}
                    FILE_FORMAT = (TYPE = PARQUET)
                    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
                """
                self.log.info(f"Loading chunk {chunk_index}")
                sf_cnx.cursor().execute(copy_sql)

                total_rows += num_rows
                pct = min(95, 15 + min(80, chunk_index * 5))

                if self.chunk_mode == "size":
                    log_msg = f"Chunk {chunk_index}: {num_rows} rows, Est. Uncompressed Size: {estimated_chunk_size_mb:.2f} MB, Parquet File Size: {chunk_file_size_mb:.2f} MB (total: {total_rows} rows)"
                else:
                    log_msg = f"Chunk {chunk_index}: {num_rows} rows, Parquet File Size: {chunk_file_size_mb:.2f} MB (total: {total_rows} rows)"
                self._emit(pct, log_msg)

            finally:
                if temp_parquet_file.exists():
                    os.remove(temp_parquet_file)

        if total_rows == 0:
            self._emit(100, "Done. No rows copied.")
        else:
            self._emit(100, f"Done. Total rows copied: {total_rows}")

    def _run_csv_upload(self, mssql_cnx, sf_cnx, query, temp_dir):
        """Upload using CSV files and COPY INTO (original method)"""
        self.log.info("Using CSV COPY INTO upload method")

        mcur = mssql_cnx.cursor()
        mcur.execute(query)
        sf_column_names = [
            re.sub(r"[^A-Za-z0-9_]", "_", desc[0]).upper() for desc in mcur.description
        ]

        # Log chunking strategy
        if self.chunk_mode == "rows":
            self.log.info(f"Chunking by rows: {self.chunk_value} rows per chunk")
            self._emit(
                15, f"Starting CSV chunked upload (by rows: {self.chunk_value})…"
            )
        else:
            self.log.info(f"Chunking by size: {self.chunk_value} MB per chunk")
            self._emit(
                15, f"Starting CSV chunked upload (by size: {self.chunk_value} MB)…"
            )

        total_rows = 0
        current_chunk_rows = []
        current_chunk_size = 0
        target_chunk_size_bytes = (
            self.chunk_value * 1024 * 1024 if self.chunk_mode == "size" else None
        )
        estimated_chunk_size_mb = 0.0
        chunk_index = 0

        while True:
            if self.chunk_mode == "rows":
                # Fetch by row count
                rows = mcur.fetchmany(self.chunk_value)
                if not rows:
                    break
                chunk_rows_to_write = rows
                estimated_chunk_size_bytes = sum(
                    self._estimate_row_size(row) for row in rows
                )
                estimated_chunk_size_mb = estimated_chunk_size_bytes / (1024 * 1024)

            else:
                # Fetch by size - accumulate rows until size threshold
                fetched_any = False
                while current_chunk_size < target_chunk_size_bytes or not fetched_any:
                    rows = mcur.fetchmany(1000)
                    if not rows:
                        break
                    fetched_any = True

                    for row in rows:
                        row_size = self._estimate_row_size(row)
                        current_chunk_rows.append(row)
                        current_chunk_size += row_size

                        if current_chunk_size >= target_chunk_size_bytes:
                            break

                    if not rows:
                        break

                # Check if we have any rows to process (either EOF or size reached)
                if not current_chunk_rows:
                    break

                chunk_rows_to_write = current_chunk_rows
                estimated_chunk_size_mb = current_chunk_size / (1024 * 1024)

                # Reset for next chunk
                current_chunk_rows = []
                current_chunk_size = 0

            chunk_index += 1
            temp_csv_file = (
                temp_dir / f"snowflake_stage_{os.getpid()}_chunk_{chunk_index}.csv.gz"
            )

            try:
                # Write chunk to compressed CSV
                with gzip.open(
                    temp_csv_file, "wt", newline="", encoding="utf-8"
                ) as gz_file:
                    writer = csv.writer(
                        gz_file, delimiter="|", quoting=csv.QUOTE_MINIMAL
                    )
                    writer.writerow(sf_column_names)
                    writer.writerows(chunk_rows_to_write)

                chunk_file_size_mb = temp_csv_file.stat().st_size / (1024 * 1024)

                # Upload chunk to Snowflake stage
                put_sql = f"PUT 'file://{temp_csv_file.as_posix()}' @~/{self.target_table.lower()}_staging OVERWRITE=TRUE"
                self.log.info(f"Uploading chunk {chunk_index}: {put_sql}")
                sf_cnx.cursor().execute(put_sql)

                # Load chunk into table
                copy_sql = f"""
                    COPY INTO {self.target_db}.{self.target_schema}.{self.target_table} ({", ".join(sf_column_names)})
                    FROM @~/{self.target_table.lower()}_staging/{temp_csv_file.name}
                    FILE_FORMAT = (
                        TYPE = CSV
                        FIELD_DELIMITER = '|'
                        SKIP_HEADER = 1
                        COMPRESSION = GZIP
                    )
                """
                self.log.info(f"Loading chunk {chunk_index}")
                sf_cnx.cursor().execute(copy_sql)

                total_rows += len(chunk_rows_to_write)
                # Simple progress based on chunks processed
                pct = min(95, 15 + min(80, chunk_index * 5))

                log_msg = f"Chunk {chunk_index}: {len(chunk_rows_to_write)} rows, Est. Uncompressed Size: {estimated_chunk_size_mb:.2f} MB, Compressed File Size: {chunk_file_size_mb:.2f} MB (total: {total_rows} rows)"
                self._emit(pct, log_msg)

            finally:
                if temp_csv_file.exists():
                    os.remove(temp_csv_file)

        if total_rows == 0:
            self._emit(100, "Done. No rows copied.")
        else:
            self._emit(100, f"Done. Total rows copied: {total_rows}")


class MainWindow(QMainWindow):
    def __init__(self):
        super().__init__()
        load_dotenv()
        base_dir = Path(getattr(sys, "_MEIPASS", Path(__file__).resolve().parent))
        self.logs_dir = base_dir / "logs"
        self.logs_dir.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.log_path = str(self.logs_dir / f"run_{ts}.log")

        # Configure logging to file (default) and a dedicated in-memory logger for UI display
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s | %(levelname)s | %(message)s",
            handlers=[logging.FileHandler(self.log_path, encoding="utf-8", mode="w")],
        )
        self.log = logging.getLogger("migrator")
        install_excepthook(self.log)

        self.setWindowTitle("MS SQL→ Snowflake Data Migrator")
        self.setWindowIcon(QIcon("app.ico"))
        self.resize(1000, 750)
        self.threadpool = QtCore.QThreadPool()

        self._mssql_conn_str: Optional[str] = None
        self._sf_params: Optional[dict] = None
        self.log.info("SQL Server → Snowflake Data Migrator (Vertical Config)")
        self.log.info("Logging to %s", self.log_path)

        self._build_ui()

    def _get_env(self, key: str, default: str = "") -> str:
        return os.getenv(key, default).strip()

    def _toggle_sql_auth_fields(self, use_windows_auth: bool):
        """Toggle User/Password fields based on Windows Auth checkbox."""
        # SQL Login fields are enabled/visible when Windows Auth is OFF
        is_sql_login = not use_windows_auth

        self.src_user.setEnabled(is_sql_login)
        self.lbl_src_user.setEnabled(is_sql_login)
        self.src_password.setEnabled(is_sql_login)
        self.lbl_src_password.setEnabled(is_sql_login)

        if use_windows_auth:
            self.src_user.setPlaceholderText("(not needed for Windows Auth)")
            self.src_password.setPlaceholderText("(not needed for Windows Auth)")
        else:
            self.src_user.setPlaceholderText("")
            self.src_password.setPlaceholderText("")

    # def _
    def _update_status_icon(self, label: QLabel, is_ok: bool):
        """Updates the label with a Green Check or Red Cross icon."""
        if is_ok:
            label.setText("✅")
            label.setToolTip("Connection OK")
            label.setStyleSheet("font-size: 14pt;")
        else:
            label.setText("❌")
            label.setToolTip("Connection Failed")
            label.setStyleSheet("font-size: 14pt; color: red;")
        label.adjustSize()

    def _update_chunking_mode_ui(self):
        """
        Disables size-based chunking if Pandas upload is selected, as size chunking is not
        fully supported for this method and reverts to row-based in the worker.
        """
        is_pandas_selected = self.chk_pandas.isChecked()

        # If Pandas is selected, disable size chunking and force 'By Row Count' mode
        if is_pandas_selected:
            self.radio_chunk_size.setEnabled(False)
            # If size was previously checked, revert to rows
            if self.radio_chunk_size.isChecked():
                self.radio_chunk_rows.setChecked(True)
        else:
            # Re-enable size chunking for CSV and Parquet methods
            self.radio_chunk_size.setEnabled(True)

    def _build_ui(self):
        # 1. Main Tab Widget
        self.tabs = QTabWidget()
        self.setCentralWidget(self.tabs)

        # 2. Build Config Tab
        config_tab = QWidget()
        config_layout = QVBoxLayout(config_tab)  # Main vertical split layout

        # --- TOP HALF: Source and Target Groups (Horizontal Layout) ---
        config_top_widget = QWidget()
        config_top_layout = QHBoxLayout(config_top_widget)
        config_top_layout.setContentsMargins(0, 0, 0, 0)

        # 3. Build Source (SQL Server) Section
        src_group = QGroupBox("Source: SQL Server (Windows Auth / SQL Login)")
        src_layout = QGridLayout(src_group)
        self.src_server = QLineEdit(self._get_env("SQLSERVER_SERVER"))
        self.src_database = QLineEdit(self._get_env("SQLSERVER_DATABASE"))
        # NEW: User and Password fields
        self.src_user = QLineEdit(self._get_env("SQLSERVER_USER"))
        self.src_password = QLineEdit(self._get_env("SQLSERVER_PASSWORD"))
        self.src_password.setEchoMode(QLineEdit.Password)

        self.src_driver = QLineEdit(
            self._get_env("SQLSERVER_DRIVER", "ODBC Driver 17 for SQL Server")
        )
        # NEW: Windows Auth Checkbox (Default to True, as it was the original behavior)
        # self.chk_use_windows_auth = QCheckBox("Use Windows Authentication (Trusted Connection)")
        # self.chk_use_windows_auth.setChecked(self._get_env("SQLSERVER_USE_WINDOWS_AUTH", "true").lower() in ("1", "true", "yes"))
        # self.chk_use_windows_auth.toggled.connect(self._toggle_sql_auth_fields)

        self.chk_use_windows_auth = QCheckBox(
            "Use Windows Authentication (Trusted Connection)"
        )
        self.chk_use_windows_auth.setChecked(
            self._get_env("SQLSERVER_USE_WINDOWS_AUTH", "true").lower()
            in ("1", "true", "yes")
        )
        self.chk_use_windows_auth.toggled.connect(self._toggle_sql_auth_fields)

        self.btn_src_connect = QPushButton("Connect")
        self.btn_src_connect.clicked.connect(self.connect_sqlserver)
        self.lbl_src_status = QLabel("❌")  # Status icon label (e.g., ❌, ✅)

        self.src_schema_combo = QComboBox()
        self.src_table_list = QListWidget()
        self.btn_src_load = QPushButton("Load Schemas & Tables")
        self.btn_src_load.clicked.connect(self.load_sqlserver_objects)

        self.chk_use_custom_query = QCheckBox("Use Custom SQL Query")
        self.chk_use_custom_query.toggled.connect(self._toggle_query_mode)
        self.txt_custom_query = QtWidgets.QPlainTextEdit()
        self.txt_custom_query.setPlaceholderText(
            "Enter your custom SQL query here...\nExample: SELECT col1, col2 FROM schema.table WHERE condition"
        )
        self.txt_custom_query.setMinimumHeight(100)

        # Analyze button for estimating rows/size
        self.btn_analyze = QPushButton("Analyze Source (Optional)")
        self.btn_analyze.clicked.connect(self.analyze_source)
        self.btn_analyze.setToolTip(
            "Estimates total rows and data size. May take time for large datasets or complex queries."
        )
        self.lbl_analysis_result = QLabel("")
        self.lbl_analysis_result.setStyleSheet("color: #0066cc; font-weight: bold;")

        r = 0
        src_layout.addWidget(QLabel("Server"), r, 0)
        src_layout.addWidget(self.src_server, r, 1)
        r += 1
        src_layout.addWidget(QLabel("Database (optional)"), r, 0)
        src_layout.addWidget(self.src_database, r, 1)
        r += 1
        src_layout.addWidget(self.chk_use_windows_auth, r, 0, 1, 2)  # NEW Checkbox
        r += 1
        # NEW: Added User/Password fields
        self.lbl_src_user = QLabel("User (SQL Login)")
        src_layout.addWidget(self.lbl_src_user, r, 0)
        src_layout.addWidget(self.src_user, r, 1)
        r += 1
        self.lbl_src_password = QLabel("Password (SQL Login)")
        src_layout.addWidget(self.lbl_src_password, r, 0)
        src_layout.addWidget(self.src_password, r, 1)
        r += 1

        src_layout.addWidget(QLabel("ODBC Driver"), r, 0)
        src_layout.addWidget(self.src_driver, r, 1)
        r += 1
        h_connect_layout = QHBoxLayout()
        h_connect_layout.addWidget(self.btn_src_connect)
        h_connect_layout.addWidget(self.lbl_src_status)
        h_connect_layout.addStretch()
        src_layout.addLayout(h_connect_layout, r, 0)
        src_layout.addWidget(self.btn_src_load, r, 1)
        r += 1
        src_layout.addWidget(self.chk_use_custom_query, r, 0, 1, 2)
        r += 1

        # Schemas and Tables Section (Minimized when Query is active)
        self.lbl_schema = QLabel("Schemas")
        src_layout.addWidget(self.lbl_schema, r, 0, alignment=QtCore.Qt.AlignTop)
        src_layout.addWidget(self.src_schema_combo, r, 1, alignment=QtCore.Qt.AlignTop)
        r += 1
        self.lbl_tables = QLabel("Tables (select one)")
        src_layout.addWidget(self.lbl_tables, r, 0, 3, 1, alignment=QtCore.Qt.AlignTop)
        self.src_table_list.setMaximumHeight(16777215)
        src_layout.addWidget(self.src_table_list, r, 1, 3, 1)
        r += 3

        # Custom Query Section (Maximized when Query is active)
        self.lbl_custom_query = QLabel("Custom Query")
        src_layout.addWidget(self.lbl_custom_query, r, 0, alignment=QtCore.Qt.AlignTop)
        src_layout.addWidget(self.txt_custom_query, r, 1, 3, 1)
        src_layout.setRowStretch(r, 5)
        r += 3

        # Analyze button and result label
        src_layout.addWidget(self.btn_analyze, r, 0)
        src_layout.addWidget(self.lbl_analysis_result, r, 1)

        self._toggle_query_mode(False)
        self.src_schema_combo.currentTextChanged.connect(
            self._load_sqlserver_tables_for_schema
        )

        # 4. Build Target (Snowflake) Section
        tgt_group = QGroupBox("Target: Snowflake")
        tgt_layout = QGridLayout(tgt_group)
        self.sf_account = QLineEdit(self._get_env("SNOWFLAKE_ACCOUNT"))
        self.sf_user = QLineEdit(self._get_env("SNOWFLAKE_USER"))
        self.sf_password = QLineEdit(self._get_env("SNOWFLAKE_PASSWORD"))
        self.sf_password.setEchoMode(QLineEdit.Password)
        self.sf_role = QLineEdit(self._get_env("SNOWFLAKE_ROLE"))
        self.sf_warehouse = QLineEdit(self._get_env("SNOWFLAKE_WAREHOUSE"))
        self.sf_database = QLineEdit(self._get_env("SNOWFLAKE_DATABASE"))
        self.sf_schema_combo = QComboBox()
        preset_schema = self._get_env("SNOWFLAKE_SCHEMA")
        if preset_schema:
            self.sf_schema_combo.addItem(preset_schema)
        self.chk_use_sso = QCheckBox("Use SSO (External Browser)")
        self.chk_use_sso.setChecked(
            self._get_env("SNOWFLAKE_USE_SSO", "true").lower() in ("1", "true", "yes")
        )
        self.chk_use_sso.toggled.connect(self._toggle_password_field)
        self.btn_tgt_connect = QPushButton("Connect")
        self.btn_tgt_connect.clicked.connect(self.connect_snowflake)
        self.lbl_tgt_status = QLabel("")  # Status icon label
        self.btn_tgt_load = QPushButton("Load Schemas")
        self.btn_tgt_load.clicked.connect(self.load_snowflake_schemas)

        t = 0
        tgt_layout.addWidget(QLabel("Account"), t, 0)
        tgt_layout.addWidget(self.sf_account, t, 1)
        t += 1
        tgt_layout.addWidget(QLabel("User"), t, 0)
        tgt_layout.addWidget(self.sf_user, t, 1)
        t += 1
        tgt_layout.addWidget(QLabel("Password"), t, 0)
        tgt_layout.addWidget(self.sf_password, t, 1)
        self.lbl_password = tgt_layout.itemAtPosition(t, 0).widget()
        t += 1
        tgt_layout.addWidget(self.chk_use_sso, t, 0, 1, 2)
        t += 1
        tgt_layout.addWidget(QLabel("Role"), t, 0)
        tgt_layout.addWidget(self.sf_role, t, 1)
        t += 1
        tgt_layout.addWidget(QLabel("Warehouse"), t, 0)
        tgt_layout.addWidget(self.sf_warehouse, t, 1)
        t += 1
        tgt_layout.addWidget(QLabel("Database"), t, 0)
        tgt_layout.addWidget(self.sf_database, t, 1)
        t += 1
        h_connect_layout_tgt = QHBoxLayout()
        h_connect_layout_tgt.addWidget(self.btn_tgt_connect)
        h_connect_layout_tgt.addWidget(self.lbl_tgt_status)
        h_connect_layout_tgt.addStretch()
        tgt_layout.addLayout(h_connect_layout_tgt, t, 0)
        tgt_layout.addWidget(self.btn_tgt_load, t, 1)
        t += 1
        tgt_layout.addWidget(QLabel("Schemas"), t, 0)
        tgt_layout.addWidget(self.sf_schema_combo, t, 1)

        self._toggle_password_field(self.chk_use_sso.isChecked())

        # Add Source and Target groups to the TOP HALF container
        config_top_layout.addWidget(src_group, 1)
        config_top_layout.addWidget(tgt_group, 1)

        # --- BOTTOM HALF: Log Output Group (MAXIMIZED) ---
        status_group = QGroupBox("Live Log Output")
        status_layout = QVBoxLayout(status_group)

        self.log_output = QPlainTextEdit()
        self.log_output.setReadOnly(True)
        self.log_output.setPlaceholderText(
            "Configuration status, connection results, and migration logs will appear here..."
        )
        self.log_output.setMaximumBlockCount(1000)
        status_layout.addWidget(self.log_output, 1)

        self.btn_open_logs = QPushButton("Open Logs Folder")
        self.btn_open_logs.clicked.connect(self.open_logs_folder)
        self.log_hint = QLabel(f"Logs file: {self.log_path}")

        log_h_layout = QHBoxLayout()
        log_h_layout.addWidget(self.btn_open_logs)
        log_h_layout.addWidget(self.log_hint, 1)
        status_layout.addLayout(log_h_layout)

        # Add TOP and BOTTOM to Config Tab layout
        config_layout.addWidget(
            config_top_widget, 0
        )  # Top config section gets minimal vertical space
        config_layout.addWidget(
            status_group, 1
        )  # Log output section expands to fill space

        self.tabs.addTab(config_tab, "Config")

        # 5. Build Migration Tab (Controls and Status Bar only)
        migration_tab = QWidget()
        migration_layout = QVBoxLayout(migration_tab)

        # Migration controls GroupBox
        controls_group = QGroupBox("Migration Settings")
        cl = QGridLayout(controls_group)
        self.target_table_name = QLineEdit(self._get_env("TARGET_TABLE"))

        # Upload method selection
        upload_method_label = QLabel("Upload Method")
        self.upload_method_group = QGroupBox("Select Upload Method")
        upload_method_layout = QVBoxLayout(self.upload_method_group)

        self.chk_pandas = QCheckBox("Pandas write_pandas (in-memory)")
        self.chk_csv = QCheckBox("CSV COPY INTO")
        self.chk_parquet = QCheckBox("Parquet COPY INTO")

        # Set default from env or use CSV
        default_method = self._get_env("UPLOAD_METHOD", "csv").lower()
        if default_method == "pandas":
            self.chk_pandas.setChecked(True)
        elif default_method == "parquet":
            self.chk_parquet.setChecked(True)
        else:
            self.chk_csv.setChecked(True)

        # Connect to mutual exclusion logic
        self.chk_pandas.toggled.connect(
            lambda checked: self._handle_upload_method_toggle(self.chk_pandas, checked)
        )
        self.chk_csv.toggled.connect(
            lambda checked: self._handle_upload_method_toggle(self.chk_csv, checked)
        )
        self.chk_parquet.toggled.connect(
            lambda checked: self._handle_upload_method_toggle(self.chk_parquet, checked)
        )

        upload_method_layout.addWidget(self.chk_pandas)
        upload_method_layout.addWidget(self.chk_csv)
        upload_method_layout.addWidget(self.chk_parquet)

        # Chunking options
        self.chunk_group = QButtonGroup()
        self.radio_chunk_rows = QRadioButton("By Row Count")
        self.radio_chunk_size = QRadioButton("By Data Size (MB)")
        self.chunk_group.addButton(self.radio_chunk_rows)
        self.chunk_group.addButton(self.radio_chunk_size)

        chunk_mode = self._get_env("CHUNK_MODE", "rows")
        if chunk_mode == "size":
            self.radio_chunk_size.setChecked(True)
        else:
            self.radio_chunk_rows.setChecked(True)

        self.radio_chunk_rows.toggled.connect(self._toggle_chunk_inputs)

        self.chunk_rows_input = QSpinBox()
        self.chunk_rows_input.setRange(100, 1_000_000)
        self.chunk_rows_input.setSingleStep(1000)
        self.chunk_rows_input.setValue(
            int(self._get_env("CHUNK_SIZE", "100000") or 100000)
        )

        self.chunk_size_input = QDoubleSpinBox()
        self.chunk_size_input.setRange(1, 1000)
        self.chunk_size_input.setSingleStep(10)
        self.chunk_size_input.setDecimals(1)
        self.chunk_size_input.setSuffix(" MB")
        self.chunk_size_input.setValue(
            float(self._get_env("CHUNK_SIZE_MB", "50") or 50)
        )

        self.chk_create = QCheckBox("Create target table if missing")
        self.chk_create.setChecked(
            self._get_env("CREATE_TABLE_IF_MISSING", "true").lower()
            in ("1", "true", "yes")
        )
        self.chk_truncate = QCheckBox("Truncate target table before load")
        self.chk_truncate.setChecked(
            self._get_env("TRUNCATE_BEFORE_LOAD", "false").lower()
            in ("1", "true", "yes")
        )
        self.btn_sync = QPushButton("Start Sync")
        self.btn_sync.clicked.connect(self.start_sync)

        i = 0
        cl.addWidget(QLabel("Target Table Name"), i, 0)
        cl.addWidget(self.target_table_name, i, 1)
        i += 1
        cl.addWidget(upload_method_label, i, 0, alignment=QtCore.Qt.AlignTop)
        cl.addWidget(self.upload_method_group, i, 1)
        i += 1
        cl.addWidget(QLabel("Chunking Strategy"), i, 0)
        chunk_radio_layout = QHBoxLayout()
        chunk_radio_layout.addWidget(self.radio_chunk_rows)
        chunk_radio_layout.addWidget(self.radio_chunk_size)
        chunk_radio_layout.addStretch()
        cl.addLayout(chunk_radio_layout, i, 1)
        i += 1
        cl.addWidget(QLabel("Rows per Chunk"), i, 0)
        cl.addWidget(self.chunk_rows_input, i, 1)
        self.lbl_chunk_rows = cl.itemAtPosition(i, 0).widget()
        i += 1
        cl.addWidget(QLabel("MB per Chunk"), i, 0)
        cl.addWidget(self.chunk_size_input, i, 1)
        self.lbl_chunk_size = cl.itemAtPosition(i, 0).widget()
        # NEW: Ensure initial UI state is correct
        QtCore.QTimer.singleShot(0, self._update_chunking_mode_ui)

        i += 1
        cl.addWidget(self.chk_create, i, 0)
        cl.addWidget(self.chk_truncate, i, 1)
        i += 1
        cl.addWidget(self.btn_sync, i, 0, 1, 2)

        self._toggle_chunk_inputs(self.radio_chunk_rows.isChecked())

        # Status Bar only (Progress and Status Label)
        status_widget = QWidget()
        status_layout = QHBoxLayout(status_widget)
        self.progress = QProgressBar()
        self.progress.setValue(0)
        self.status_label = QLabel("Idle")
        status_layout.addWidget(self.progress, 1)
        status_layout.addWidget(self.status_label)

        # Add groups to Migration Tab
        migration_layout.addWidget(controls_group)
        migration_layout.addWidget(status_widget)
        migration_layout.addStretch(1)  # Stretch to fill space below controls

        self.tabs.addTab(migration_tab, "Migration")

        self.tabs.setCurrentIndex(0)  # Start on Config tab
        # ✅ Force initial state setup
        self._toggle_sql_auth_fields(self.chk_use_windows_auth.isChecked())

    def _toggle_query_mode(self, use_custom: bool):
        # Tables/Schemas
        self.src_schema_combo.setEnabled(not use_custom)
        self.src_schema_combo.setVisible(not use_custom)
        self.src_table_list.setEnabled(not use_custom)
        self.src_table_list.setVisible(not use_custom)
        self.btn_src_load.setEnabled(not use_custom)
        self.lbl_schema.setVisible(not use_custom)
        self.lbl_tables.setVisible(not use_custom)

        # Custom Query
        self.txt_custom_query.setEnabled(use_custom)
        self.txt_custom_query.setVisible(use_custom)
        self.lbl_custom_query.setVisible(use_custom)

        # Clear analysis result when toggling
        self.lbl_analysis_result.setText("")

        # Maximize/Minimize the vertical space for the relevant input
        if use_custom:
            self.src_table_list.setMaximumHeight(0)  # Minimize tables height
            self.txt_custom_query.setMinimumHeight(
                200
            )  # Ensure query box has enough starting height
            self.txt_custom_query.setSizePolicy(
                QtWidgets.QSizePolicy.Expanding, QtWidgets.QSizePolicy.Expanding
            )
        else:
            self.src_table_list.setMaximumHeight(16777215)  # Restore tables height
            self.txt_custom_query.setMinimumHeight(100)
            self.txt_custom_query.setSizePolicy(
                QtWidgets.QSizePolicy.Expanding, QtWidgets.QSizePolicy.Minimum
            )

    def _toggle_password_field(self, use_sso: bool):
        self.sf_password.setEnabled(not use_sso)
        self.lbl_password.setEnabled(not use_sso)
        if use_sso:
            self.sf_password.setPlaceholderText("(not needed for SSO)")
        else:
            self.sf_password.setPlaceholderText("")

    def _toggle_chunk_inputs(self, use_rows: bool):
        self.chunk_rows_input.setEnabled(use_rows)
        self.lbl_chunk_rows.setEnabled(use_rows)
        self.chunk_size_input.setEnabled(not use_rows)
        self.lbl_chunk_size.setEnabled(not use_rows)

    def _handle_upload_method_toggle(self, checkbox: QCheckBox, checked: bool):
        """Ensures only one upload method checkbox is checked at a time AND updates chunking options."""
        if checked:
            # Uncheck others
            if checkbox != self.chk_pandas:
                self.chk_pandas.setChecked(False)
            if checkbox != self.chk_csv:
                self.chk_csv.setChecked(False)
            if checkbox != self.chk_parquet:
                self.chk_parquet.setChecked(False)
            # Re-check this one (in case all were unchecked)
            checkbox.setChecked(True)
        else:
            # Don't allow unchecking if it's the last one checked
            if not (
                self.chk_pandas.isChecked()
                or self.chk_csv.isChecked()
                or self.chk_parquet.isChecked()
            ):
                checkbox.setChecked(True)

        # NEW: Update chunking options based on the final selection
        self._update_chunking_mode_ui()

    def open_logs_folder(self):
        QDesktopServices.openUrl(QUrl.fromLocalFile(str(self.logs_dir)))

    def connect_sqlserver(self):
        server = self.src_server.text().strip()
        database = self.src_database.text().strip()
        driver = self.src_driver.text().strip() or "ODBC Driver 17 for SQL Server"
        # NEW: Authentication mode and credentials
        use_windows_auth = self.chk_use_windows_auth.isChecked()
        user = self.src_user.text().strip()
        password = self.src_password.text().strip()

        self.log_output.appendPlainText(
            f"\n[{datetime.now().strftime('%H:%M:%S')}] Attempting SQL Server connection..."
        )

        if not server:
            QMessageBox.warning(
                self,
                "Missing",
                "Please enter SQL Server (hostname, hostname\\instance, or hostname,port).",
            )
            self._update_status_icon(self.lbl_src_status, False)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ERROR: Server name is missing."
            )
            return

        # Authentication check
        if not use_windows_auth and (not user or not password):
            QMessageBox.warning(
                self, "Missing", "Please enter User and Password for SQL Login."
            )
            self._update_status_icon(self.lbl_src_status, False)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ERROR: Missing SQL Login credentials."
            )
            return

        parts = [f"DRIVER={{{driver}}}", f"SERVER={server}"]
        if database:
            parts.append(f"DATABASE={database}")

        # CONDITIONAL AUTHENTICATION LOGIC
        if use_windows_auth:
            parts.append("Trusted_Connection=Yes")
            auth_method = "Windows Authentication"
        else:
            parts.append(f"UID={user}")
            parts.append(f"PWD={password}")
            auth_method = "SQL Login"

        conn_str = ";".join(parts) + ";"

        try:
            self.log.info(
                "Testing SQL Server connection to %s (database=%s, auth=%s)",
                server,
                database or "<default>",
                auth_method,
            )
            cnx = pyodbc.connect(conn_str, timeout=5)
            cnx.close()
            self._mssql_conn_str = conn_str
            self._update_status_icon(self.lbl_src_status, True)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ✅ SQL Server Connection OK ({auth_method})."
            )
            QMessageBox.information(
                self, "SQL Server", f"Connection OK ({auth_method})."
            )
        except Exception as e:
            self._mssql_conn_str = None
            self._update_status_icon(self.lbl_src_status, False)
            # Mask sensitive parts for log display only if it's SQL Login
            if not use_windows_auth:
                masked_conn_str = conn_str.replace(password, "***").replace(
                    user, "<user>"
                )
            else:
                masked_conn_str = conn_str.replace(server, "<server>")

            self.log.exception("SQL Server connection failed: %s", e)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ❌ SQL Server Connection Failed: {e}"
            )
            QMessageBox.critical(
                self,
                "SQL Server",
                f"Connection failed: {e}\n\nBuilt conn string (masked): {masked_conn_str}",
            )

    def load_sqlserver_objects(self):
        if not self._mssql_conn_str:
            QMessageBox.warning(self, "SQL Server", "Connect first.")
            return
        self.log_output.appendPlainText(
            f"\n[{datetime.now().strftime('%H:%M:%S')}] Loading SQL Server schemas..."
        )
        try:
            self.log.info("Loading SQL Server schemas…")
            cnx = pyodbc.connect(self._mssql_conn_str)
            cur = cnx.cursor()
            cur.execute(
                "SELECT DISTINCT TABLE_SCHEMA FROM INFORMATION_SCHEMA.TABLES ORDER BY 1"
            )
            schemas = [r[0] for r in cur.fetchall()]

            # Disconnect/Reconnect signal to prevent firing on clear/add
            try:
                self.src_schema_combo.currentTextChanged.disconnect()
            except TypeError:
                pass
            self.src_schema_combo.clear()
            self.src_table_list.clear()

            self.src_schema_combo.addItems(schemas)
            self.src_schema_combo.currentTextChanged.connect(
                self._load_sqlserver_tables_for_schema
            )

            if schemas:
                self.log_output.appendPlainText(
                    f"[{datetime.now().strftime('%H:%M:%S')}] Loaded {len(schemas)} schemas."
                )
                self._load_sqlserver_tables_for_schema(schemas[0])
            else:
                self.log_output.appendPlainText(
                    f"[{datetime.now().strftime('%H:%M:%S')}] No schemas found."
                )

        except Exception as e:
            self.log.exception("Failed to load SQL Server objects: %s", e)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ERROR loading objects: {e}"
            )
            QMessageBox.critical(self, "SQL Server", f"Failed to load objects: {e}")
        finally:
            try:
                cnx.close()
            except Exception:
                pass

    def _load_sqlserver_tables_for_schema(self, schema: str):
        if not self.src_schema_combo.isVisible() or not schema:
            self.src_table_list.clear()
            return

        try:
            self.log.info("Loading tables for schema %s", schema)
            cnx = pyodbc.connect(self._mssql_conn_str)
            cur = cnx.cursor()
            cur.execute(
                "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA=? ORDER BY 1",
                (schema,),
            )
            tables = [r[0] for r in cur.fetchall()]
            self.src_table_list.clear()
            for table in tables:
                self.src_table_list.addItem(table)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] Loaded {len(tables)} tables for schema '{schema}'."
            )
        except Exception as e:
            self.log.exception("Failed to load tables for schema %s: %s", schema, e)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ERROR loading tables for '{schema}': {e}"
            )
            QMessageBox.critical(
                self, "SQL Server", f"Failed to load tables for {schema}: {e}"
            )
        finally:
            try:
                cnx.close()
            except Exception:
                pass

    def connect_snowflake(self):
        account = self.sf_account.text().strip()
        user = self.sf_user.text().strip()
        role = self.sf_role.text().strip()
        warehouse = self.sf_warehouse.text().strip()
        database = self.sf_database.text().strip()
        use_sso = self.chk_use_sso.isChecked()
        self.log_output.appendPlainText(
            f"\n[{datetime.now().strftime('%H:%M:%S')}] Attempting Snowflake connection..."
        )

        if not all([account, user, role, warehouse, database]):
            QMessageBox.warning(
                self, "Snowflake", "Enter account, user, role, warehouse, and database."
            )
            self._update_status_icon(self.lbl_tgt_status, False)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ERROR: Missing required connection parameters."
            )
            return

        params = dict(
            account=account,
            user=user,
            role=role,
            warehouse=warehouse,
            database=database,
        )

        if use_sso:
            params["authenticator"] = "externalbrowser"
            auth_method = "SSO"
        else:
            password = self.sf_password.text().strip()
            if not password:
                QMessageBox.warning(
                    self, "Snowflake", "Enter password for normal login."
                )
                self._update_status_icon(self.lbl_tgt_status, False)
                self.log_output.appendPlainText(
                    f"[{datetime.now().strftime('%H:%M:%S')}] ERROR: Password required for normal login."
                )
                return
            params["password"] = password
            auth_method = "username/password"

        try:
            self.log.info(
                "Testing Snowflake connection to %s (role=%s, wh=%s, db=%s, auth=%s)",
                account,
                role,
                warehouse,
                database,
                auth_method,
            )
            cnx = sf.connect(**params)
            cnx.close()
            self._sf_params = params
            self._update_status_icon(self.lbl_tgt_status, True)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ✅ Snowflake Connection OK ({auth_method})."
            )
            QMessageBox.information(
                self, "Snowflake", f"Connection OK ({auth_method})."
            )
        except Exception as e:
            self._sf_params = None
            self._update_status_icon(self.lbl_tgt_status, False)
            self.log.exception("Snowflake connection failed: %s", e)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ❌ Snowflake Connection Failed: {e}"
            )
            QMessageBox.critical(self, "Snowflake", f"Connection failed: {e}")

    def load_snowflake_schemas(self):
        if not self._sf_params:
            QMessageBox.warning(self, "Snowflake", "Connect first.")
            return
        self.log_output.appendPlainText(
            f"\n[{datetime.now().strftime('%H:%M:%S')}] Loading Snowflake schemas..."
        )
        try:
            self.log.info("Loading Snowflake schemas…")
            cnx = sf.connect(**self._sf_params)
            cur = cnx.cursor()
            cur.execute("SHOW SCHEMAS")
            schemas = sorted({row[1] for row in cur.fetchall()})
            self.sf_schema_combo.clear()
            self.sf_schema_combo.addItems(schemas)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] Loaded {len(schemas)} Snowflake schemas."
            )
        except Exception as e:
            self.log.exception("Failed to load Snowflake schemas: %s", e)
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] ERROR loading Snowflake schemas: {e}"
            )
            QMessageBox.critical(self, "Snowflake", f"Failed to load schemas: {e}")
        finally:
            try:
                cnx.close()
            except Exception:
                pass

    def analyze_source(self):
        """Analyze source to estimate total rows and data size (optional, can be slow)"""
        if not self._mssql_conn_str:
            QMessageBox.warning(self, "SQL Server", "Connect to SQL Server first.")
            return

        use_custom_query = self.chk_use_custom_query.isChecked()

        # Warn for custom queries
        if use_custom_query:
            custom_query = self.txt_custom_query.toPlainText().strip()
            if not custom_query:
                QMessageBox.warning(self, "Source", "Enter a custom SQL query first.")
                return

            reply = QMessageBox.question(
                self,
                "Analyze Custom Query",
                "⚠️ Analyzing a custom query with COUNT(*) might take considerable time, "
                "especially for complex queries or large datasets.\n\n"
                "This is optional - you can skip this and directly start the sync.\n\n"
                "Do you want to proceed with the analysis?",
                QMessageBox.Yes | QMessageBox.No,
                QMessageBox.No,
            )
            if reply == QMessageBox.No:
                return
        else:
            schema = self.src_schema_combo.currentText()
            selected_items = self.src_table_list.selectedItems()
            if not schema or not selected_items:
                QMessageBox.warning(
                    self, "Source", "Select a schema and a table first."
                )
                return
            source_table = selected_items[0].text()

        self.lbl_analysis_result.setText("Analyzing... (this may take a while)")
        self.btn_analyze.setEnabled(False)
        self.log_output.appendPlainText(
            f"\n[{datetime.now().strftime('%H:%M:%S')}] Starting source analysis..."
        )
        QtWidgets.QApplication.processEvents()  # Update UI

        try:
            cnx = pyodbc.connect(self._mssql_conn_str)
            cur = cnx.cursor()

            if use_custom_query:
                count_query = f"SELECT COUNT(*) FROM ({custom_query}) AS subquery_count"
                sample_query = (
                    f"SELECT TOP 1000 * FROM ({custom_query}) AS subquery_sample"
                )
            else:
                count_query = f"SELECT COUNT(*) FROM [{schema}].[{source_table}]"
                sample_query = f"SELECT TOP 1000 * FROM [{schema}].[{source_table}]"

            # Get row count
            self.log.info("Executing count query...")
            cur.execute(count_query)
            total_rows = cur.fetchone()[0]

            # Sample rows to estimate size
            self.log.info("Sampling rows to estimate size...")
            cur.execute(sample_query)
            sample_rows = cur.fetchall()

            if sample_rows:
                # Calculate average row size from sample
                total_sample_size = sum(
                    self._estimate_row_size(row) for row in sample_rows
                )
                avg_row_size = total_sample_size / len(sample_rows)
                estimated_total_size_mb = (total_rows * avg_row_size) / (1024 * 1024)

                result_text = f"📊 Estimated: {total_rows:,} rows / {estimated_total_size_mb:.2f} MB (uncompressed)"
                self.lbl_analysis_result.setText(result_text)
                self.log_output.appendPlainText(
                    f"[{datetime.now().strftime('%H:%M:%S')}] Analysis complete: {result_text}"
                )
                self.log.info(
                    "Analysis complete: %s rows, %.2f MB estimated",
                    total_rows,
                    estimated_total_size_mb,
                )
            else:
                self.lbl_analysis_result.setText("⚠️ No data found")
                self.log_output.appendPlainText(
                    f"[{datetime.now().strftime('%H:%M:%S')}] Analysis complete: No data found"
                )

            cnx.close()

        except Exception as e:
            self.log.exception("Analysis failed: %s", e)
            self.lbl_analysis_result.setText(f"❌ Analysis failed: {str(e)[:50]}")
            self.log_output.appendPlainText(
                f"[{datetime.now().strftime('%H:%M:%S')}] Analysis failed: {e}"
            )
            QMessageBox.warning(
                self, "Analysis Error", f"Could not analyze source:\n{e}"
            )
        finally:
            self.btn_analyze.setEnabled(True)

    def _estimate_row_size(self, row) -> int:
        """Estimate the size of a row in bytes"""
        size = 0
        for value in row:
            if value is None:
                size += 1  # Minimal size for NULL
            elif isinstance(value, (int, float)):
                size += 8
            elif isinstance(value, bool):
                size += 1
            elif isinstance(value, str):
                size += len(value.encode("utf-8"))
            elif isinstance(value, bytes):
                size += len(value)
            else:
                size += len(str(value).encode("utf-8"))
        return size

    def start_sync(self):
        if not self._mssql_conn_str:
            QMessageBox.warning(self, "SQL Server", "Connect to SQL Server first.")
            self.tabs.setCurrentIndex(0)
            return
        if not self._sf_params:
            QMessageBox.warning(self, "Snowflake", "Connect to Snowflake first.")
            self.tabs.setCurrentIndex(0)
            return

        # Determine upload method
        if self.chk_pandas.isChecked():
            upload_method = "pandas"
        elif self.chk_csv.isChecked():
            upload_method = "csv"
        elif self.chk_parquet.isChecked():
            upload_method = "parquet"
        else:
            QMessageBox.warning(
                self, "Upload Method", "Please select an upload method."
            )
            return

        use_custom_query = self.chk_use_custom_query.isChecked()
        custom_query = None

        if use_custom_query:
            custom_query = self.txt_custom_query.toPlainText().strip()
            if not custom_query:
                QMessageBox.warning(self, "Source", "Enter a custom SQL query.")
                self.tabs.setCurrentIndex(0)
                return
            schema = ""
            source_table = "custom_query"
        else:
            schema = self.src_schema_combo.currentText()
            selected_items = self.src_table_list.selectedItems()
            if not schema or not selected_items:
                QMessageBox.warning(self, "Source", "Select a schema and a table.")
                self.tabs.setCurrentIndex(0)
                return
            source_table = selected_items[0].text()

        target_table = self.target_table_name.text().strip()
        if not target_table:
            if use_custom_query:
                QMessageBox.warning(
                    self,
                    "Target",
                    "Enter a target table name for custom query results.",
                )
                return
            else:
                target_table = source_table
        target_table = target_table.upper()

        # Determine chunking mode
        if self.radio_chunk_rows.isChecked():
            chunk_mode = "rows"
            chunk_value = int(self.chunk_rows_input.value())
        else:
            chunk_mode = "size"
            chunk_value = int(self.chunk_size_input.value())

        target_db = self.sf_database.text().strip().upper()
        target_schema = (self.sf_schema_combo.currentText().strip() or "PUBLIC").upper()
        create_table = self.chk_create.isChecked()
        truncate_before = self.chk_truncate.isChecked()

        # Clear status widgets and update log
        self.progress.setValue(0)
        self.log_output.appendPlainText(
            f"\n--- Starting Sync at {datetime.now().strftime('%Y-%m-%d %H:%M:%S')} ---"
        )
        self.log_output.appendPlainText(
            f"[{datetime.now().strftime('%H:%M:%S')}] Upload Method: {upload_method.upper()}"
        )
        self.status_label.setText("Preparing...")
        self.tabs.setCurrentIndex(1)  # Switch to Migration tab

        if use_custom_query:
            self.log.info(
                "Starting sync with custom query -> %s.%s.%s (method=%s, chunk_mode=%s, chunk_value=%s)",
                target_db,
                target_schema,
                target_table,
                upload_method,
                chunk_mode,
                chunk_value,
            )
        else:
            self.log.info(
                "Starting sync -> %s.%s.%s (method=%s, chunk_mode=%s, chunk_value=%s) from %s.%s",
                target_db,
                target_schema,
                target_table,
                upload_method,
                chunk_mode,
                chunk_value,
                schema,
                source_table,
            )

        worker = SyncWorker(
            mssql_conn_str=self._mssql_conn_str,
            sf_params=self._sf_params,
            source_schema=schema,
            source_table=source_table,
            target_db=target_db,
            target_schema=target_schema,
            target_table=target_table,
            chunk_mode=chunk_mode,
            chunk_value=chunk_value,
            upload_method=upload_method,
            create_table=create_table,
            truncate_before=truncate_before,
            log_path=self.log_path,
            custom_query=custom_query,
        )
        worker.signals.progress.connect(self._on_progress)
        worker.signals.error.connect(self._on_error)
        worker.signals.finished.connect(self._on_finished)
        self.btn_sync.setEnabled(False)
        self.threadpool.start(worker)

    def _on_progress(self, pct: int, msg: str):
        self.progress.setValue(pct)
        # Display the final log message of the chunk to the status label
        status_msg = msg.split(" | ")[-1]
        self.status_label.setText(f"Running: {status_msg}")
        # Append the full log line (including timestamp and level from the worker) to the log output
        self.log_output.appendPlainText(
            f"[{datetime.now().strftime('%H:%M:%S')}] {status_msg}"
        )

    def _on_error(self, message: str):
        self.btn_sync.setEnabled(True)
        self.status_label.setText("Error")
        self.log_output.appendPlainText(f"\n--- ERROR ---")
        self.log_output.appendPlainText(
            f"[{datetime.now().strftime('%H:%M:%S')}] Migration failed: {message}"
        )
        self.log_output.appendPlainText(
            f"[{datetime.now().strftime('%H:%M:%S')}] See full log file: {self.log_path}"
        )
        QMessageBox.critical(self, "Sync error", message + f"\n\nLogs: {self.log_path}")

    def _on_finished(self):
        self.btn_sync.setEnabled(True)
        self.status_label.setText(f"Done")
        self.log_output.appendPlainText(f"\n--- DONE ---")
        self.log_output.appendPlainText(
            f"[{datetime.now().strftime('%H:%M:%S')}] Sync complete. Full log file: {self.log_path}"
        )


def main():
    app = QApplication(sys.argv)
    w = MainWindow()
    w.show()
    sys.exit(app.exec_())


if __name__ == "__main__":
    main()
