package org.example;

import org.apache.iceberg.*;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileAppender;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

class DeleteRecord {
    Schema schema;
    Record record;
    String fieldName;

    public DeleteRecord(Schema schema, Record record, String fieldName) {
        this.schema = schema;
        this.record = record;
        this.fieldName = fieldName;
    }

    int fieldId() {
        return this.schema.findField(this.fieldName).fieldId();
    }
}

public class Driver {

    public static void main(String[] args) throws SQLException, NoSuchTableException, IOException {
        SparkSession spark = SparkSession.builder()
                .appName("CSV to Iceberg REST Catalog").master("local[*]")
                // Iceberg REST Catalog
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
                .config("spark.jars.packages",
                        "org.apache.iceberg:iceberg-aws-bundle:1.6.1,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1")

                .getOrCreate();

        spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.test");

        spark.sql("CREATE OR REPLACE TABLE iceberg.test.test_merge_on_read_deletes (\n" +
                "    dt     date,\n" +
                "    number integer,\n" +
                "    letter string\n" +
                ")\n" +
                "USING iceberg\n" +
                "TBLPROPERTIES (\n" +
                "    'write.delete.mode'='merge-on-read',\n" +
                "    'write.update.mode'='merge-on-read',\n" +
                "    'write.merge.mode'='merge-on-read',\n" +
                "    'format-version'='2'\n" +
                ");");
        spark.sql("INSERT INTO iceberg.test.test_merge_on_read_deletes\n" +
                "VALUES\n" +
                "    (CAST('2023-03-01' AS date), 1, 'a'),\n" +
                "    (CAST('2023-03-02' AS date), 2, 'b'),\n" +
                "    (CAST('2023-03-03' AS date), 3, 'c'),\n" +
                "    (CAST('2023-03-04' AS date), 4, 'd'),\n" +
                "    (CAST('2023-03-05' AS date), 5, 'e'),\n" +
                "    (CAST('2023-03-06' AS date), 6, 'f'),\n" +
                "    (CAST('2023-03-07' AS date), 7, 'g'),\n" +
                "    (CAST('2023-03-08' AS date), 8, 'h'),\n" +
                "    (CAST('2023-03-09' AS date), 9, 'i'),\n" +
                "    (CAST('2023-03-10' AS date), 10, 'j'),\n" +
                "    (CAST('2023-03-11' AS date), 11, 'k'),\n" +
                "    (CAST('2023-03-12' AS date), 12, 'l');");
        spark.sql("DELETE FROM iceberg.test.test_merge_on_read_deletes WHERE number > 4 AND number < 7");
        Map<String, String> properties = new HashMap<>();
        properties.put(CatalogProperties.URI, "http://127.0.0.1:8181");
        properties.put(CatalogProperties.WAREHOUSE_LOCATION, "s3://iceberg-tpch/");
        properties.put("io-impl", "org.apache.iceberg.aws.s3.S3FileIO");
        properties.put("s3.access-key-id", "admin");
        properties.put("s3.secret-access-key", "password");
        properties.put("s3.endpoint", "http://127.0.0.1:9002");
        properties.put("s3.path-style-access", "true");
        properties.put("s3.region", "us-east-1");

        RESTCatalog restCatalog = new RESTCatalog();
        restCatalog.initialize("rest", properties);

        TableIdentifier tableId = TableIdentifier.of("test", "test_merge_on_read_deletes");
        Table table = restCatalog.loadTable(tableId);
        System.out.println("Loaded table: " + table.name());

        RowDelta rowDelta = table.newRowDelta();
        PartitionSpec spec = table.spec();

        List<DeleteRecord> deleteRecords = new ArrayList<>();

        Schema number = table.schema().select("number");
        Record deleteRecord0 = GenericRecord.create(number);
        deleteRecord0.setField("number", 3);
        deleteRecords.add(new DeleteRecord(number, deleteRecord0, "number"));

        Schema letter = table.schema().select("letter");
        Record deleteRecord1 = GenericRecord.create(letter);
        deleteRecord1.setField("letter", "k");
        deleteRecords.add(new DeleteRecord(letter, deleteRecord1, "letter"));

        for (int i = 0; i < deleteRecords.size(); i++) {
            String deleteFilePath = "s3://iceberg-tpch/test/test_merge_on_read_deletes/data/equality-delete-file-" + i + ".parquet";
            OutputFile outputFile = table.io().newOutputFile(deleteFilePath);

            FileAppender<Record> appender = Parquet.write(outputFile)
                    .schema(deleteRecords.get(i).schema)
                    .createWriterFunc(GenericParquetWriter::buildWriter)
                    .build();

            appender.add(deleteRecords.get(i).record);
            appender.close();

            PartitionData partitionData = new PartitionData(table.spec().partitionType());

            DeleteFile deleteFile = FileMetadata.deleteFileBuilder(spec)
                    .ofEqualityDeletes(deleteRecords.get(i).fieldId())
                    .withFormat(FileFormat.PARQUET)
                    .withPath(deleteFilePath)
                    .withPartition(partitionData)
                    .withFileSizeInBytes(appender.length())
                    .withMetrics(appender.metrics())
                    .withSplitOffsets(appender.splitOffsets())
                    .withSortOrder(table.sortOrder())
                    .build();

            rowDelta.addDeletes(deleteFile);
        }
        rowDelta.commit();

        spark.sql("INSERT INTO iceberg.test.test_merge_on_read_deletes VALUES (CAST('2023-03-30' AS date), 6, 'z');");

        writeCompositeEqualityDeletes(spark, restCatalog);
        writeRequiredEqualityDeletes(spark, restCatalog);
        writeRenamedEqualityDeletes(spark, restCatalog);
        writeEvolvedEqualityDeletes(spark, restCatalog);
        writeSharedPositionDeletes(spark, restCatalog);
    }

    // Two data files A (ids 1..4) and B (ids 11..14), deleted by two position delete files:
    // - shared: (A, 1), (B, 2), which holds the positions of both data files;
    // - repeated: (A, 1), (A, 3), which deletes again the row that `shared` deletes.
    // Only ids 2, 4 and 13 are deleted.
    static void writeSharedPositionDeletes(SparkSession spark, RESTCatalog restCatalog) throws IOException {
        spark.sql("CREATE OR REPLACE TABLE iceberg.test.test_position_deletes_shared (\n" +
                "    id   integer,\n" +
                "    note string\n" +
                ")\n" +
                "USING iceberg\n" +
                "TBLPROPERTIES ('format-version'='2');");

        Table table = restCatalog.loadTable(TableIdentifier.of("test", "test_position_deletes_shared"));
        String dir = "s3://iceberg-tpch/test/test_position_deletes_shared/data/";
        DataFile dataA = writeDataFile(table, dir + "data-file-a.parquet", 1);
        DataFile dataB = writeDataFile(table, dir + "data-file-b.parquet", 11);
        table.newAppend().appendFile(dataA).appendFile(dataB).commit();

        String pathA = dataA.path().toString();
        String pathB = dataB.path().toString();
        DeleteFile shared = writePositionDeletes(table, dir + "position-delete-file-shared.parquet",
                new String[] {pathA, pathB}, new long[] {1, 2});
        DeleteFile repeated = writePositionDeletes(table, dir + "position-delete-file-repeated.parquet",
                new String[] {pathA, pathA}, new long[] {1, 3});
        table.newRowDelta().addDeletes(shared).addDeletes(repeated).commit();
    }

    // A data file of 4 rows with ids from `firstId`, in the order of their positions.
    static DataFile writeDataFile(Table table, String path, int firstId) throws IOException {
        DataWriter<Record> writer = Parquet.writeData(table.io().newOutputFile(path))
                .schema(table.schema())
                .withSpec(table.spec())
                .withPartition(new PartitionData(table.spec().partitionType()))
                .createWriterFunc(GenericParquetWriter::buildWriter)
                .build();
        try {
            for (int i = 0; i < 4; i++) {
                Record record = GenericRecord.create(table.schema());
                record.setField("id", firstId + i);
                record.setField("note", "pos " + i);
                writer.write(record);
            }
        } finally {
            writer.close();
        }
        return writer.toDataFile();
    }

    // A position delete file of the (path, pos) entries, given sorted as the spec requires.
    static DeleteFile writePositionDeletes(Table table, String path, String[] paths, long[] positions)
            throws IOException {
        // No `forTable`, which would set a row schema: the file only has `file_path` and `pos`.
        PositionDeleteWriter<Record> writer = Parquet.writeDeletes(table.io().newOutputFile(path))
                .withSpec(table.spec())
                .withPartition(new PartitionData(table.spec().partitionType()))
                .createWriterFunc(GenericParquetWriter::buildWriter)
                .buildPositionWriter();
        try {
            for (int i = 0; i < paths.length; i++) {
                PositionDelete<Record> delete = PositionDelete.create();
                writer.write(delete.set(paths[i], positions[i], null));
            }
        } finally {
            writer.close();
        }
        return writer.toDeleteFile();
    }

    // An equality delete file on (id, name) with the rows (1, 'a'), (NULL, 'n') and (4, NULL).
    // A data row is deleted only when it equals a delete row on both columns, and a NULL delete
    // value matches a NULL column value, so only r1, r4 and r7 are deleted.
    static void writeCompositeEqualityDeletes(SparkSession spark, RESTCatalog restCatalog) throws IOException {
        spark.sql("CREATE OR REPLACE TABLE iceberg.test.test_equality_deletes_composite (\n" +
                "    id   integer,\n" +
                "    name string,\n" +
                "    note string\n" +
                ")\n" +
                "USING iceberg\n" +
                "TBLPROPERTIES ('format-version'='2');");
        spark.sql("INSERT INTO iceberg.test.test_equality_deletes_composite\n" +
                "VALUES\n" +
                "    (1, 'a', 'r1'),\n" +
                "    (1, 'b', 'r2'),\n" +
                "    (2, 'a', 'r3'),\n" +
                "    (CAST(NULL AS int), 'n', 'r4'),\n" +
                "    (CAST(NULL AS int), 'm', 'r5'),\n" +
                "    (3, 'n', 'r6'),\n" +
                "    (4, CAST(NULL AS string), 'r7'),\n" +
                "    (4, 'x', 'r8'),\n" +
                "    (CAST(NULL AS int), CAST(NULL AS string), 'r9');");

        Table table = restCatalog.loadTable(TableIdentifier.of("test", "test_equality_deletes_composite"));
        Schema deleteSchema = table.schema().select("id", "name");
        List<Record> deletes = new ArrayList<>();
        deletes.add(compositeDelete(deleteSchema, 1, "a"));
        deletes.add(compositeDelete(deleteSchema, null, "n"));
        deletes.add(compositeDelete(deleteSchema, 4, null));

        writeEqualityDeletes(table, deleteSchema, deletes);
    }

    // Ids 1..5, of which 2 is deleted. The required column lets a TopK on it be pushed down.
    static void writeRequiredEqualityDeletes(SparkSession spark, RESTCatalog restCatalog) throws IOException {
        spark.sql("CREATE OR REPLACE TABLE iceberg.test.test_equality_deletes_required (\n" +
                "    id   integer NOT NULL,\n" +
                "    note string\n" +
                ")\n" +
                "USING iceberg\n" +
                "TBLPROPERTIES ('format-version'='2');");
        spark.sql("INSERT INTO iceberg.test.test_equality_deletes_required\n" +
                "VALUES (1, 'r1'), (2, 'r2'), (3, 'r3'), (4, 'r4'), (5, 'r5');");

        Table table = restCatalog.loadTable(TableIdentifier.of("test", "test_equality_deletes_required"));
        Schema deleteSchema = table.schema().select("id");
        Record delete = GenericRecord.create(deleteSchema);
        delete.setField("id", 2);
        writeEqualityDeletes(table, deleteSchema, List.of(delete));
    }

    // Rows (1, 3), (2, 8), (3, 9) with an equality delete of a = 3. After a is
    // renamed to k and b to a, the delete still applies to field id 1.
    static void writeRenamedEqualityDeletes(SparkSession spark, RESTCatalog restCatalog) throws IOException {
        spark.sql("CREATE OR REPLACE TABLE iceberg.test.test_equality_deletes_renamed (\n" +
                "    a integer NOT NULL,\n" +
                "    b integer NOT NULL\n" +
                ")\n" +
                "USING iceberg\n" +
                "TBLPROPERTIES ('format-version'='2');");
        spark.sql("INSERT INTO iceberg.test.test_equality_deletes_renamed\n" +
                "VALUES (1, 3), (2, 8), (3, 9);");

        Table table = restCatalog.loadTable(TableIdentifier.of("test", "test_equality_deletes_renamed"));
        Schema deleteSchema = table.schema().select("a");
        Record delete = GenericRecord.create(deleteSchema);
        delete.setField("a", 3);
        writeEqualityDeletes(table, deleteSchema, List.of(delete));

        spark.sql("ALTER TABLE iceberg.test.test_equality_deletes_renamed RENAME COLUMN a TO k");
        spark.sql("ALTER TABLE iceberg.test.test_equality_deletes_renamed RENAME COLUMN b TO a");
    }

    // Equality deletes on a later-dropped column (`drop_col = 'rm'`) and an int column
    // later promoted to bigint (`score = 30`), followed by adding an optional `tag` column.
    static void writeEvolvedEqualityDeletes(SparkSession spark, RESTCatalog restCatalog) throws IOException {
        spark.sql("CREATE OR REPLACE TABLE iceberg.test.test_equality_deletes_evolved (\n" +
                "    id       integer NOT NULL,\n" +
                "    drop_col string,\n" +
                "    score    integer\n" +
                ")\n" +
                "USING iceberg\n" +
                "TBLPROPERTIES ('format-version'='2');");
        spark.sql("INSERT INTO iceberg.test.test_equality_deletes_evolved\n" +
                "VALUES (1, 'rm', 10), (2, 'ok', 20), (3, 'ok', 30), (4, 'ok', 40);");

        Table table = restCatalog.loadTable(TableIdentifier.of("test", "test_equality_deletes_evolved"));
        Schema dropSchema = table.schema().select("drop_col");
        Record delDrop = GenericRecord.create(dropSchema);
        delDrop.setField("drop_col", "rm");
        writeEqualityDeletesNamed(table, dropSchema, List.of(delDrop), "equality-delete-drop.parquet");

        table = restCatalog.loadTable(TableIdentifier.of("test", "test_equality_deletes_evolved"));
        Schema scoreSchema = table.schema().select("score");
        Record delScore = GenericRecord.create(scoreSchema);
        delScore.setField("score", 30);
        writeEqualityDeletesNamed(table, scoreSchema, List.of(delScore), "equality-delete-score.parquet");

        spark.sql("ALTER TABLE iceberg.test.test_equality_deletes_evolved DROP COLUMN drop_col");
        spark.sql("ALTER TABLE iceberg.test.test_equality_deletes_evolved ALTER COLUMN score TYPE bigint");
        spark.sql("ALTER TABLE iceberg.test.test_equality_deletes_evolved ADD COLUMN tag string");
    }

    // Delete the rows equal to one of `deletes` on the columns of `deleteSchema`.
    static void writeEqualityDeletes(Table table, Schema deleteSchema, List<Record> deletes) throws IOException {
        writeEqualityDeletesNamed(table, deleteSchema, deletes, "equality-delete-file.parquet");
    }

    static void writeEqualityDeletesNamed(Table table, Schema deleteSchema, List<Record> deletes, String fileName)
            throws IOException {
        String deleteFilePath = table.location() + "/data/" + fileName;
        OutputFile outputFile = table.io().newOutputFile(deleteFilePath);
        FileAppender<Record> appender = Parquet.write(outputFile)
                .schema(deleteSchema)
                .createWriterFunc(GenericParquetWriter::buildWriter)
                .build();
        appender.addAll(deletes);
        appender.close();

        PartitionSpec spec = table.spec();
        DeleteFile deleteFile = FileMetadata.deleteFileBuilder(spec)
                .ofEqualityDeletes(deleteSchema.columns().stream().mapToInt(field -> field.fieldId()).toArray())
                .withFormat(FileFormat.PARQUET)
                .withPath(deleteFilePath)
                .withPartition(new PartitionData(spec.partitionType()))
                .withFileSizeInBytes(appender.length())
                .withMetrics(appender.metrics())
                .withSplitOffsets(appender.splitOffsets())
                .withSortOrder(table.sortOrder())
                .build();
        table.newRowDelta().addDeletes(deleteFile).commit();
    }

    static Record compositeDelete(Schema schema, Integer id, String name) {
        Record record = GenericRecord.create(schema);
        record.setField("id", id);
        record.setField("name", name);
        return record;
    }
}
