import pyarrow as pa
import pyarrow.ipc as ipc


def main():
    table = pa.table({"id": [1, 2], "name": ["alice", "bob"]})

    with open("sample.arrow", "wb") as f:
        with ipc.new_file(f, table.schema) as writer:
            writer.write_table(table)

    with open("sample.arrow_stream", "wb") as f:
        with ipc.new_stream(f, table.schema) as writer:
            writer.write_table(table)

    # Names OPAQUE, a type internal to Databend, which files must not be able to name.
    opaque = pa.field(
        "o",
        pa.list_(pa.field("item", pa.uint64(), nullable=False), 2),
        nullable=False,
        metadata={"Extension": "Opaque"},
    )
    schema = pa.schema([pa.field("id", pa.int64()), opaque])
    table = pa.table({"id": [1], "o": [[1, 2]]}, schema=schema)
    with open("opaque.arrow", "wb") as f:
        with ipc.new_file(f, schema) as writer:
            writer.write_table(table)


if __name__ == "__main__":
    main()
