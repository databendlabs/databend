"""Check executed COPY and PRESIGN statements after history ETL completes."""

from urllib.parse import urlsplit
from uuid import uuid4

from check_history_etl import WRITER, query, wait_for


def main():
    name = f"hash_test_{uuid4().hex}"
    query(WRITER, f"CREATE STAGE {name}")
    try:
        query(WRITER, f"CREATE TABLE {name} (n INT)")
        exports, imports, downloads = [], [], []
        for n in (1, 2, 3):
            path = f"@{name}/batch/{n}.csv"
            _, export_id = query(
                WRITER,
                f"COPY INTO {path} FROM (SELECT {n}) FILE_FORMAT=(TYPE=CSV) "
                "SINGLE=TRUE INCLUDE_QUERY_ID=FALSE USE_RAW_PATH=TRUE",
            )
            exports.append(export_id)
            rows, download_id = query(WRITER, f"PRESIGN DOWNLOAD {path}")
            assert urlsplit(rows[0][2]).path.endswith(f"/batch/{n}.csv")
            downloads.append(download_id)

        for files, expected in [
            ("'1.csv'", [["1"]]),
            ("'2.csv','3.csv'", [["1"], ["2"], ["3"]]),
        ]:
            _, import_id = query(
                WRITER,
                f"COPY INTO {name} FROM @{name}/batch/ FILES=({files}) FILE_FORMAT=(TYPE=CSV)",
            )
            imports.append(import_id)
            rows, _ = query(WRITER, f"SELECT n FROM {name} ORDER BY n")
            assert rows == expected, rows

        transfers = []
        for n in (1, 2):
            query(
                WRITER,
                f"COPY INTO @{name}/day{n}/ FROM (SELECT {n} AS n) FILE_FORMAT=(TYPE=PARQUET)",
            )
            _, transfer_id = query(
                WRITER,
                f"COPY INTO @{name}/out{n}/ FROM (SELECT * FROM @{name}/day{n}/) FILE_FORMAT=(TYPE=PARQUET)",
            )
            transfers.append(transfer_id)
            rows, _ = query(WRITER, f"SELECT n FROM @{name}/out{n}/")
            assert rows == [[str(n)]], rows

        # Pass only this run's IDs to the history-enabled SQL logic suite.
        groups = {
            "export": exports,
            "import": imports,
            "download": downloads,
            "transfer": transfers,
        }
        values = [f"('{kind}', '{qid}')" for kind, ids in groups.items() for qid in ids]
        query(WRITER, "CREATE OR REPLACE TABLE copy_hash_ids (kind STRING, qid STRING)")
        query(WRITER, "INSERT INTO copy_hash_ids VALUES " + ", ".join(values))

        def history_ready():
            rows, _ = query(
                WRITER,
                "SELECT count(*) FROM system_history.query_history h "
                "JOIN copy_hash_ids i ON h.query_id = i.qid WHERE h.log_type = 2",
            )
            return int(rows[0][0]) == len(values)

        wait_for("COPY and PRESIGN history", history_ready)
    finally:
        query(WRITER, f"DROP TABLE IF EXISTS {name}")
        query(WRITER, f"DROP STAGE {name}")


if __name__ == "__main__":
    main()
