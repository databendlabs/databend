from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

spark = (
    SparkSession.builder.appName("CSV to Iceberg REST Catalog")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    .config("spark.sql.catalog.iceberg", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.iceberg.type", "rest")
    .config("spark.sql.catalog.iceberg.uri", "http://127.0.0.1:8181")
    .config("spark.sql.catalog.iceberg.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.iceberg.warehouse", "s3://iceberg-tpch/")
    .config("spark.sql.catalog.iceberg.s3.access-key-id", "admin")
    .config("spark.sql.catalog.iceberg.s3.secret-access-key", "password")
    .config("spark.sql.catalog.iceberg.s3.path-style-access", "true")
    .config("spark.sql.catalog.iceberg.s3.endpoint", "http://127.0.0.1:9002")
    .config("spark.sql.catalog.iceberg.client.region", "us-east-1")
    .config(
        "spark.jars.packages",
        "org.apache.iceberg:iceberg-aws-bundle:1.10.0,org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0",
    )
    # for delete file
    .config("spark.sql.shuffle.partitions", "1")
    # for delete file
    .config("spark.default.parallelism", "1")
    .getOrCreate()
)

spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.test")

spark.sql(f"DROP TABLE IF EXISTS iceberg.test.t1;")
spark.sql(f"DROP TABLE IF EXISTS iceberg.test.t1_orc;")
spark.sql("DROP TABLE IF EXISTS iceberg.test.t_variant_metadata;")

# Parquet
spark.sql(f"""
CREATE TABLE iceberg.test.t1 (
  c1 INT,
  c2 INT,
  c3 STRING
)
USING iceberg;
""")

spark.sql(
    f"""INSERT INTO iceberg.test.t1 VALUES (0, 0, 'a'), (1, 1, 'b'), (2, 2, 'c'), (3, 3, 'd'), (4, null, null);"""
)

# ORC
spark.sql(f"""
CREATE TABLE iceberg.test.t1_orc (
  c1 INT,
  c2 INT,
  c3 STRING
)
USING iceberg
TBLPROPERTIES (
  'write.format.default'='orc'
);
""")

spark.sql(
    f"""INSERT INTO iceberg.test.t1_orc VALUES (0, 0, 'a'), (1, 1, 'b'), (2, 2, 'c'), (3, 3, 'd'), (4, null, null);"""
)

# create nested table
spark.sql("DROP TABLE IF EXISTS iceberg.test.t_nested")
data = [
    (1, ("Alice", 30), (("A1", 1), 10)),
    (2, ("Bob", 25), (("B1", 2), 20)),
    (3, ("Charlie", 35), (("C1", 3), 30)),
    (4, None, None),
]

# Create DataFrame and write
schema = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField(
            "item",
            StructType(
                [
                    StructField("name", StringType(), True),
                    StructField("age", IntegerType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "item_2",
            StructType(
                [
                    StructField(
                        "item",
                        StructType(
                            [
                                StructField("name", StringType(), True),
                                StructField("level", IntegerType(), True),
                            ]
                        ),
                        True,
                    ),
                    StructField("level", IntegerType(), True),
                ]
            ),
            True,
        ),
    ]
)

df = spark.createDataFrame(data, schema)
df.writeTo("iceberg.test.t_nested").using("iceberg").createOrReplace()

print("Table iceberg.test.t_nested created with sample data")


# Create an Iceberg v3 table with a physical variant column. Databend should be
# able to load and refresh the metadata and read projected non-variant columns.
spark.sql("""
CREATE TABLE iceberg.test.t_variant_metadata (
  id INT,
  name STRING,
  payload VARIANT
)
USING iceberg
TBLPROPERTIES (
  'format-version'='3',
  'write.parquet.shred-variants.enabled'='false'
);
""")

spark.sql("""
INSERT INTO iceberg.test.t_variant_metadata
SELECT
  1,
  'alice',
  parse_json('{"device":"ios","event":{"name":"open","count":1}}')
UNION ALL
SELECT
  2,
  'bob',
  parse_json('{"device":"android","event":{"name":"click","count":2}}');
""")

print("Table iceberg.test.t_variant_metadata created with Iceberg v3 variant data")

# One data file with a row group per 100 rows and a position delete file, so that
# deleted positions must stay aligned when row groups are pruned.
spark.sql("DROP TABLE IF EXISTS iceberg.test.t_row_groups")
spark.sql("""
CREATE TABLE iceberg.test.t_row_groups (
  k INT,
  v INT,
  s STRING
)
USING iceberg
TBLPROPERTIES (
  'format-version'='2',
  'write.delete.mode'='merge-on-read',
  'write.parquet.row-group-size-bytes'='1',
  'write.parquet.row-group-check-min-record-count'='100',
  'write.parquet.row-group-check-max-record-count'='100'
);
""")
spark.sql("""
INSERT INTO iceberg.test.t_row_groups
SELECT CAST(id AS INT), IF(id < 100, NULL, CAST(id % 10 AS INT)), concat('s', id)
FROM range(0, 1000, 1, 1)
""")
spark.sql("""
DELETE FROM iceberg.test.t_row_groups WHERE k % 100 = 7 OR k BETWEEN 300 AND 399
""")

print("Table iceberg.test.t_row_groups created with row groups and position deletes")

# Schema evolution (rename, type promotion, add top-level/nested columns, drop column),
# partition spec evolution, and merge-on-read position delete across historical + new files.
spark.sql("DROP TABLE IF EXISTS iceberg.test.t_evolved")
spark.sql("""
CREATE TABLE iceberg.test.t_evolved (
  old_id INT,
  old_name STRING,
  amt DECIMAL(10, 2),
  info STRUCT<tier: INT>,
  legacy_tag STRING
)
USING iceberg
TBLPROPERTIES (
  'format-version'='2',
  'write.delete.mode'='merge-on-read'
);
""")
spark.sql("""
INSERT INTO iceberg.test.t_evolved VALUES
  (1, 'n1', CAST(10.50 AS DECIMAL(10, 2)), named_struct('tier', 1), 'old1'),
  (2, CAST(NULL AS STRING), CAST(20.25 AS DECIMAL(10, 2)), named_struct('tier', 2), 'old2'),
  (3, 'n3', CAST(NULL AS DECIMAL(10, 2)), CAST(NULL AS STRUCT<tier: INT>), 'old3'),
  (4, 'n4', CAST(40.00 AS DECIMAL(10, 2)), named_struct('tier', 4), 'old4')
""")
spark.sql("DELETE FROM iceberg.test.t_evolved WHERE old_id = 4")
spark.sql("ALTER TABLE iceberg.test.t_evolved RENAME COLUMN old_id TO id")
spark.sql("ALTER TABLE iceberg.test.t_evolved RENAME COLUMN old_name TO cur_name")
spark.sql("ALTER TABLE iceberg.test.t_evolved ALTER COLUMN id TYPE BIGINT")
spark.sql("ALTER TABLE iceberg.test.t_evolved ALTER COLUMN amt TYPE DECIMAL(18, 2)")
spark.sql("ALTER TABLE iceberg.test.t_evolved ADD COLUMNS (region STRING, extra STRUCT<k: INT, v: STRING>)")
spark.sql("ALTER TABLE iceberg.test.t_evolved ADD COLUMN info.note STRING")
spark.sql("ALTER TABLE iceberg.test.t_evolved DROP COLUMN legacy_tag")
spark.sql("ALTER TABLE iceberg.test.t_evolved ADD PARTITION FIELD region")
spark.sql("""
INSERT INTO iceberg.test.t_evolved VALUES
  (5, 'n5', CAST(50.75 AS DECIMAL(18, 2)), named_struct('tier', 5, 'note', 'p5'), 'BR', named_struct('k', 50, 'v', 'x5')),
  (6, 'n6', CAST(60.00 AS DECIMAL(18, 2)), named_struct('tier', 6, 'note', CAST(NULL AS STRING)), 'AR', CAST(NULL AS STRUCT<k: INT, v: STRING>))
""")

print("Table iceberg.test.t_evolved created with schema/partition evolution and position deletes")

spark.stop()
