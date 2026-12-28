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

        ids = exports + imports + downloads
        id_list = ", ".join(f"'{qid}'" for qid in ids)

        def logged_hashes():
            rows, _ = query(
                WRITER,
                "SELECT query_id, query_hash, query_parameterized_hash "
                f"FROM system_history.query_history WHERE log_type = 2 AND query_id IN ({id_list})",
            )
            if len(rows) == len(ids):
                return {qid: (raw, param) for qid, raw, param in rows}

        hashes = wait_for("COPY and PRESIGN history", logged_hashes)
        for group in (exports, imports, downloads):
            assert len({hashes[q][0] for q in group}) == len(group), hashes
            assert len({hashes[q][1] for q in group}) == 1, hashes
        assert all(raw and param for raw, param in hashes.values()), hashes
        assert len({param for _, param in hashes.values()}) == 3, hashes
    finally:
        query(WRITER, f"DROP TABLE IF EXISTS {name}")
        query(WRITER, f"DROP STAGE {name}")


if __name__ == "__main__":
    main()
