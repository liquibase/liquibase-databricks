package liquibase.ext.databricks.snapshot.jvm;

import liquibase.Scope;
import liquibase.database.Database;
import liquibase.executor.Executor;
import liquibase.executor.ExecutorService;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.CachedRow;
import liquibase.snapshot.JdbcDatabaseSnapshot;
import liquibase.snapshot.JdbcDatabaseSnapshot.CachingDatabaseMetaData;
import liquibase.snapshot.SnapshotGenerator;
import liquibase.snapshot.jvm.TableSnapshotGenerator;
import liquibase.statement.SqlStatement;
import liquibase.structure.core.Catalog;
import liquibase.structure.core.Schema;
import liquibase.structure.core.Table;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Branch/boundary tests for {@link TableSnapshotGeneratorDatabricks#snapshotObject} and
 * {@link TableSnapshotGeneratorDatabricks#getQualifiedTableName}.
 */
class TableSnapshotGeneratorEdgeCaseTest {

    private DatabricksDatabase database;
    private JdbcDatabaseSnapshot snapshot;
    private CachingDatabaseMetaData metaData;
    private Executor executor;
    private TableSnapshotGeneratorDatabricks generator;

    @BeforeEach
    void setUp() {
        database = spy(new DatabricksDatabase());
        snapshot = mock(JdbcDatabaseSnapshot.class);
        metaData = mock(CachingDatabaseMetaData.class);
        executor = mock(Executor.class);
        generator = new TableSnapshotGeneratorDatabricks();
        when(snapshot.getDatabase()).thenReturn(database);
        Scope.getCurrentScope().getSingleton(ExecutorService.class).setExecutor("jdbc", database, executor);
    }

    @AfterEach
    void tearDown() {
        Scope.getCurrentScope().getSingleton(ExecutorService.class).reset();
    }

    private void givenCachedTableRow(String catalog, String schema, String tableName) throws Exception {
        Map<String, Object> tableRow = new HashMap<>();
        tableRow.put("TABLE_NAME", tableName);
        tableRow.put("TABLE_SCHEM", schema);
        tableRow.put("TABLE_CAT", catalog);
        when(snapshot.getMetaDataFromCache()).thenReturn(metaData);
        when(metaData.getTables(any(), any(), any())).thenReturn(Collections.singletonList(new CachedRow(tableRow)));
    }

    private void givenDescribeAndTblProperties(List<Map<String, ?>> describeRows,
                                               List<Map<String, ?>> tblPropertiesRows) throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(describeRows, tblPropertiesRows);
    }

    private static Map<String, Object> describeRow(String colName, Object dataType) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("COL_NAME", colName);
        row.put("DATA_TYPE", dataType);
        return row;
    }

    private static Map<String, Object> tblProperty(String key, Object value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("KEY", key);
        row.put("VALUE", value);
        return row;
    }

    private static Table exampleTable(String catalog, String schema, String name) {
        return new Table(catalog, schema, name);
    }

    @Test
    void snapshotObjectReturnsNullWhenNoCachedTableRowExists() throws Exception {
        when(snapshot.getMetaDataFromCache()).thenReturn(metaData);
        when(metaData.getTables(any(), any(), any())).thenReturn(Collections.emptyList());

        assertNull(generator.snapshotObject(exampleTable("main", "s", "t"), snapshot));
        verifyNoInteractions(executor);
    }

    @Test
    void snapshotObjectParsesDetailedInfoLocationProviderStorageOptionsAndEmptyTblProperties() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("Location", "s3://before-detailed-node-is-ignored"),
                describeRow("# Detailed Table Information", null),
                describeRow("Location", "s3://bucket/table"),
                describeRow("Provider", "PARQUET"),
                describeRow("Storage Properties", "[SerializationLibrary=org.Foo, InputFormat=Bar]")
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertNotNull(result);
        assertEquals("s3://bucket/table", result.getAttribute("Location", String.class));
        String tableFormat = result.getAttribute("tableFormat", String.class);
        assertNotNull(tableFormat);
        assertTrue(tableFormat.startsWith("PARQUET LOCATION's3://bucket/table'"));
        assertTrue(tableFormat.contains("OPTIONS (SerializationLibrary 'org.Foo', InputFormat 'Bar')"));
        assertEquals("", result.getAttribute("tblProperties", String.class));
        assertNull(result.getAttribute("partitionColumns", String.class));
        assertNull(result.getAttribute("clusteringColumns", String.class));
    }

    @Test
    void snapshotObjectIgnoresProvidersOutsideSupportedFileTypeList() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("# Detailed Table Information", null),
                describeRow("Provider", "DELTA"),
                describeRow("Storage Properties", "[a=b]")
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertNotNull(result);
        assertNull(result.getAttribute("tableFormat", String.class));
        assertNull(result.getAttribute("Location", String.class));
    }

    @Test
    void snapshotObjectAcceptsLowercaseSupportedProviderAndAppliesStorageOptionsWithoutLocation() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("# Detailed Table Information", null),
                describeRow("Provider", "parquet"),
                describeRow("Storage Properties", "[a=b]")
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("parquet OPTIONS (a 'b')", result.getAttribute("tableFormat", String.class));
    }

    @Test
    void snapshotObjectHandlesMultipleStorageOptions() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("# Detailed Table Information", null),
                describeRow("Provider", "AVRO"),
                describeRow("Storage Properties", "[first=One, second=Two]")
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("AVRO OPTIONS (first 'One', second 'Two')",
                result.getAttribute("tableFormat", String.class));
    }

    @Test
    void snapshotObjectHandlesStoragePropertiesWithoutAnyRegexMatch() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("# Detailed Table Information", null),
                describeRow("Provider", "CSV"),
                describeRow("Storage Properties", "[no-equals-sign-here]")
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("CSV", result.getAttribute("tableFormat", String.class));
    }

    @Test
    void snapshotObjectHandlesNonStringStorageProperties() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("# Detailed Table Information", null),
                describeRow("Provider", "CSV"),
                describeRow("Storage Properties", 42)
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("CSV", result.getAttribute("tableFormat", String.class));
    }

    @Test
    void snapshotObjectCollectsPartitionColumnsAndStopsAtEmptyColName() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> describe = List.of(
                describeRow("# Detailed Table Information", null),
                describeRow("# Partition Information", null),
                describeRow("# col_name", null),
                describeRow("p1", null),
                describeRow("p2", null),
                describeRow("", null),
                describeRow("p3-after-reset", null)
        );
        givenDescribeAndTblProperties(describe, Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("p1,p2", result.getAttribute("partitionColumns", String.class));
    }

    @Test
    void snapshotObjectLeavesPartitionColumnsUnsetWhenNoPartitionInformation() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertNull(result.getAttribute("partitionColumns", String.class));
    }

    @Test
    void snapshotObjectSanitizesClusteringColumnsAndSortsRemainingTblProperties() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        List<Map<String, ?>> tblProperties = List.of(
                tblProperty("delta.other", "v2"),
                tblProperty("aaa", "v1"),
                tblProperty("clusteringColumns", "[\"a\", \"b\"]")
        );
        givenDescribeAndTblProperties(Collections.emptyList(), tblProperties);

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("a, b", result.getAttribute("clusteringColumns", String.class));
        String properties = result.getAttribute("tblProperties", String.class);
        assertEquals("'aaa'='v1', 'delta.other'='v2'", properties);
        assertFalse(properties.contains("clusteringColumns"));
    }

    @Test
    void snapshotObjectEmptyTblPropertiesProducesEmptyString() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());

        Table result = (Table) generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertEquals("", result.getAttribute("tblProperties", String.class));
    }

    @Test
    void snapshotObjectSkipsShowCreateTableForDatabaseChangelogTable() throws Exception {
        givenCachedTableRow("main", "s", "databasechangelog");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());

        generator.snapshotObject(exampleTable("main", "s", "databasechangelog"), snapshot);

        verify(executor, never()).queryForObject(any(SqlStatement.class), eq(String.class));
    }

    @Test
    void snapshotObjectSkipsShowCreateTableForDatabaseChangelogLockTable() throws Exception {
        givenCachedTableRow("main", "s", "databasechangeloglock");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());

        generator.snapshotObject(exampleTable("main", "s", "databasechangeloglock"), snapshot);

        verify(executor, never()).queryForObject(any(SqlStatement.class), eq(String.class));
    }

    @Test
    void snapshotObjectExecutesShowCreateTableForRegularTableAndCachesIt() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());

        generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        verify(executor).queryForObject(any(SqlStatement.class), eq(String.class));
        verify(snapshot).setScratchData(anyString(), any());
    }

    @Test
    void snapshotObjectUsesScratchDataWhenShowCreateTableAlreadyCached() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());
        when(snapshot.getScratchData(anyString())).thenReturn("CREATE TABLE cached");

        generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        verify(executor, never()).queryForObject(any(SqlStatement.class), eq(String.class));
    }

    @Test
    void getQualifiedTableNameUsesCatalogAndSchemaFromTable() {
        DatabricksDatabase db = new DatabricksDatabase();
        Table table = new Table("main", "myschema", "mytable");

        assertEquals("main.myschema.mytable",
                TableSnapshotGeneratorDatabricks.getQualifiedTableName(table, db));
    }

    @Test
    void getQualifiedTableNameEscapesNamesThatNeedBackticks() {
        DatabricksDatabase db = new DatabricksDatabase();
        Table table = new Table("main", "my-schema", "random_table-of-stuff");

        assertEquals("main.`my-schema`.`random_table-of-stuff`",
                TableSnapshotGeneratorDatabricks.getQualifiedTableName(table, db));
    }

    @Test
    void getQualifiedTableNameFallsBackToDatabaseDefaultCatalogAndSchema() {
        DatabricksDatabase db = new DatabricksDatabase();
        db.setDefaultCatalogName("default_cat");
        db.setDefaultSchemaName("default_schema");
        Table table = new Table();
        table.setName("tbl");
        table.setSchema(new Schema((Catalog) null, (String) null));

        assertEquals("default_cat.default_schema.tbl",
                TableSnapshotGeneratorDatabricks.getQualifiedTableName(table, db));
    }

    @Test
    void getQualifiedTableNameFallsBackOnlyForMissingSchemaName() {
        DatabricksDatabase db = new DatabricksDatabase();
        db.setDefaultSchemaName("default_schema");
        Table table = new Table();
        table.setName("tbl");
        table.setSchema(new Schema("explicit_cat", (String) null));

        assertEquals("explicit_cat.default_schema.tbl",
                TableSnapshotGeneratorDatabricks.getQualifiedTableName(table, db));
    }

    @Test
    void priorityIsNoneForNonDatabricksDatabase() {
        assertEquals(SnapshotGenerator.PRIORITY_NONE,
                generator.getPriority(Table.class, mock(Database.class)));
    }

    @Test
    void priorityIsRaisedForDatabricksDatabase() {
        assertTrue(generator.getPriority(Table.class, database) > SnapshotGenerator.PRIORITY_NONE);
    }

    @Test
    void replacesCoreTableSnapshotGenerator() {
        Class<?>[] replaced = generator.replaces();
        assertArrayEquals(new Class<?>[]{TableSnapshotGenerator.class}, replaced);
    }

    @Test
    void snapshotObjectUsesCatalogAndSchemaFallbacksForShowCreateTableQuery() throws Exception {
        givenCachedTableRow("main", "s", "mytable");
        givenDescribeAndTblProperties(Collections.emptyList(), Collections.emptyList());
        List<String> sqls = new ArrayList<>();
        when(executor.queryForObject(any(SqlStatement.class), eq(String.class))).thenAnswer(invocation -> {
            sqls.add(invocation.getArgument(0, SqlStatement.class).toString());
            return "CREATE TABLE x";
        });

        generator.snapshotObject(exampleTable("main", "s", "mytable"), snapshot);

        assertFalse(sqls.isEmpty());
        assertTrue(sqls.get(0).contains("SHOW CREATE TABLE"));
    }
}
