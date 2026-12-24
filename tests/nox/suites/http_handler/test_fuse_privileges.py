"""Use a separate SQL user: the configured root user has direct global grants."""

import uuid

from .test_kill_privileges import command, succeed


def test_fuse_table_function_grants():
    name = f"fuse_access_{uuid.uuid4().hex}"
    auth = (name, "fuse_test_password")
    args = f"'default', '{name}'"

    def denied(function):
        result, rows = command(f"SELECT * FROM {function}", auth)
        assert result["error"]["code"] == 1063, result
        assert not rows

    succeed(f"CREATE USER '{name}' IDENTIFIED BY '{auth[1]}'")
    try:
        succeed(f"CREATE TABLE default.{name}(v INT)")
        succeed(f"INSERT INTO default.{name} VALUES (42)")
        denied(f"fuse_block_statistics({args})")
        denied(f"fuse_dump_snapshots({args})")
        denied(f"fuse_inverted_index({args})")

        succeed(f"GRANT SELECT ON default.{name} TO '{name}'")
        columns = succeed(f"SELECT column_name FROM fuse_block_statistics({args})", auth)
        assert columns == [["v"]]
        denied(f"FUSE_VACUUM2({args})")
        denied("fuse_vacuum_temporary_table(0)")
        denied(f"fuse_time_travel_size({args})")
        denied(f"fuse_virtual_column_build({args}, 'unused.parquet')")
    finally:
        succeed(f"DROP TABLE IF EXISTS default.{name}")
        succeed(f"DROP USER IF EXISTS '{name}'")
