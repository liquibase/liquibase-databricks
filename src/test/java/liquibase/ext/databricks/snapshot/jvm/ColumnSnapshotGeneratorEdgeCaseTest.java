package liquibase.ext.databricks.snapshot.jvm;

import liquibase.snapshot.jvm.ColumnSnapshotGenerator;

import liquibase.snapshot.SnapshotGenerator;

import liquibase.database.Database;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.CachedRow;
import liquibase.snapshot.DatabaseSnapshot;
import liquibase.snapshot.JdbcDatabaseSnapshot;
import liquibase.statement.DatabaseFunction;
import liquibase.structure.DatabaseObject;
import liquibase.structure.core.Catalog;
import liquibase.structure.core.Column;
import liquibase.structure.core.DataType;
import liquibase.structure.core.Schema;
import liquibase.structure.core.Table;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Branch/boundary tests for {@link ColumnSnapshotGeneratorDatabricks}: complex data types,
 * default value extraction, auto-increment parsing and SHOW CREATE TABLE query construction.
 */
class ColumnSnapshotGeneratorEdgeCaseTest {

    private DatabricksDatabase database;
    private JdbcDatabaseSnapshot snapshot;
    private ColumnSnapshotGeneratorDatabricks generator;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        snapshot = mock(JdbcDatabaseSnapshot.class);
        generator = new ColumnSnapshotGeneratorDatabricks();
        when(snapshot.getDatabase()).thenReturn(database);
    }

    private static Column exampleColumn(String tableName, String columnName) {
        Column column = new Column();
        column.setName(columnName);
        column.setAttribute("relation", new Table("main", "myschema", tableName));
        column.setAttribute("liquibase-complete", true);
        return column;
    }

    private static CachedRow dataTypeRow(String typeName, Integer dataTypeId) {
        Map<String, Object> row = new HashMap<>();
        row.put("TYPE_NAME", typeName);
        row.put("DATA_TYPE", dataTypeId);
        return new CachedRow(row);
    }

    @Test
    void snapshotObjectReturnsNonColumnExampleUnchanged() throws Exception {
        Table example = new Table("main", "myschema", "t");

        DatabaseObject result = generator.snapshotObject(example, snapshot);

        assertSame(example, result);
        verifyNoInteractions(snapshot);
    }

    @Test
    void snapshotObjectLeavesColumnUntouchedWhenShowCreateTableIsNotCached() throws Exception {
        Column column = exampleColumn("t", "plain");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertSame(column, result);
        assertNull(result.getDefaultValue());
        assertNull(result.getAutoIncrementInformation());
    }

    @Test
    void snapshotObjectExtractsLiteralDefaultValue() throws Exception {
        Column column = exampleColumn("t", "num");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (num INT DEFAULT 42) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertEquals("42", result.getDefaultValue());
    }

    @Test
    void snapshotObjectCreatesDatabaseFunctionForFunctionDefault() throws Exception {
        Column column = exampleColumn("t", "eventTime");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (eventTime TIMESTAMP DEFAULT current_timestamp()) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertEquals(new DatabaseFunction("current_timestamp()"), result.getDefaultValue());
    }

    @Test
    void snapshotObjectStripsSingleQuotesFromStringColumnDefault() throws Exception {
        Column column = exampleColumn("t", "name");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (name STRING DEFAULT 'john') USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertEquals("john", result.getDefaultValue());
    }

    @Test
    void snapshotObjectStripsDoubleQuotesFromStringColumnDefault() throws Exception {
        Column column = exampleColumn("t", "nickname");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (nickname STRING DEFAULT \"johnny\") USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertEquals("johnny", result.getDefaultValue());
    }

    @Test
    void snapshotObjectIgnoresDefaultValueNull() throws Exception {
        Column column = exampleColumn("t", "nullablecol");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (nullablecol INT DEFAULT NULL) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertNull(result.getDefaultValue());
    }

    @Test
    void snapshotObjectIgnoresDefaultValueNullCaseInsensitive() throws Exception {
        Column column = exampleColumn("t", "nullablecol");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (nullablecol INT DEFAULT null) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertNull(result.getDefaultValue());
    }

    @Test
    void snapshotObjectParsesGeneratedByDefaultAutoIncrementWithNotNull() throws Exception {
        Column column = exampleColumn("t", "id");
        when(snapshot.getScratchData(anyString())).thenReturn(
                "CREATE TABLE main.myschema.t (id BIGINT NOT NULL GENERATED BY DEFAULT AS IDENTITY " +
                        "(START WITH 5 INCREMENT BY 3)) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        Column.AutoIncrementInformation info = result.getAutoIncrementInformation();
        assertNotNull(info);
        assertEquals(5, info.getStartWith().intValue());
        assertEquals(3, info.getIncrementBy().intValue());
        assertEquals("BY DEFAULT", info.getGenerationType());
    }

    @Test
    void snapshotObjectParsesGeneratedAlwaysAutoIncrementWithoutNotNull() throws Exception {
        Column column = exampleColumn("t", "id");
        when(snapshot.getScratchData(anyString())).thenReturn(
                "CREATE TABLE main.myschema.t (id BIGINT GENERATED ALWAYS AS IDENTITY " +
                        "(START WITH 1 INCREMENT BY 1)) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        Column.AutoIncrementInformation info = result.getAutoIncrementInformation();
        assertNotNull(info);
        assertEquals(1, info.getStartWith().intValue());
        assertEquals(1, info.getIncrementBy().intValue());
        assertEquals("ALWAYS", info.getGenerationType());
    }

    @Test
    void snapshotObjectLeavesAutoIncrementUnsetWhenIdentityClauseIsMissing() throws Exception {
        Column column = exampleColumn("t", "id");
        when(snapshot.getScratchData(anyString()))
                .thenReturn("CREATE TABLE main.myschema.t (id BIGINT NOT NULL) USING delta");

        Column result = (Column) generator.snapshotObject(column, snapshot);

        assertNull(result.getAutoIncrementInformation());
    }

    @Test
    void readDataTypeKeepsArrayMapAndStructTypesIntact() throws Exception {
        DataType array = generator.readDataType(dataTypeRow("ARRAY<INT>", 2003), new Column(), database);
        DataType map = generator.readDataType(dataTypeRow("MAP<STRING,INT>", 2003), new Column(), database);
        DataType struct = generator.readDataType(dataTypeRow("STRUCT<a:INT>", 2003), new Column(), database);

        assertEquals("ARRAY<INT>", array.getTypeName());
        assertEquals(2003, array.getDataTypeId());
        assertEquals("MAP<STRING,INT>", map.getTypeName());
        assertEquals("STRUCT<a:INT>", struct.getTypeName());
    }

    @Test
    void readDataTypeDelegatesRegularDatabricksTypesToCoreImplementation() throws Exception {
        DataType result = generator.readDataType(dataTypeRow("INT", 4), new Column(), database);

        assertEquals("INT", result.getTypeName());
    }

    /**
     * Boundary: a null TYPE_NAME falls through to the core implementation, which calls
     * AbstractJdbcDatabase.dataTypeIsNotModifiable(null) and NPEs. Databricks metadata should
     * always provide TYPE_NAME, but the advertised null guard in readDataType does not protect callers.
     */
    @Test
    void readDataTypeNullTypeNameThrowsNpeInCoreDelegation() {
        Column column = new Column();
        column.setName("c");

        assertThrows(NullPointerException.class,
                () -> generator.readDataType(dataTypeRow(null, 12), column, database));
    }

    @Test
    void readDataTypeUsesCoreImplementationForNonDatabricksDatabase() throws Exception {
        Database otherDatabase = mock(Database.class);

        DataType result = generator.readDataType(dataTypeRow("ARRAY<INT>", 2003), new Column(), otherDatabase);

        assertEquals("ARRAY<INT>", result.getTypeName());
    }

    @Test
    void getShowCreateTableQueryFallsBackToDatabaseDefaultCatalogAndSchema() throws Exception {
        database.setDefaultCatalogName("default_cat");
        database.setDefaultSchemaName("default_schema");
        Column column = new Column();
        column.setName("c");
        Table relation = new Table();
        relation.setName("tbl");
        relation.setSchema(new Schema((Catalog) null, (String) null));
        column.setAttribute("relation", relation);

        String query = ColumnSnapshotGeneratorDatabricks.getShowCreateTableQuery(snapshot, column);

        assertEquals("SHOW CREATE TABLE default_cat.default_schema.tbl;", query);
    }

    @Test
    void getShowCreateTableQueryEscapesDashedTableName() {
        Column column = new Column();
        column.setName("c");
        column.setAttribute("relation", new Table("main", "myschema", "random_table-of-stuff"));

        String query = ColumnSnapshotGeneratorDatabricks.getShowCreateTableQuery(snapshot, column);

        assertEquals("SHOW CREATE TABLE main.myschema.`random_table-of-stuff`;", query);
    }

    @Test
    void priorityIsNoneForNonDatabricksDatabase() {
        assertEquals(SnapshotGenerator.PRIORITY_NONE,
                generator.getPriority(Column.class, mock(Database.class)));
    }

    @Test
    void replacesCoreColumnSnapshotGenerator() {
        assertArrayEquals(new Class<?>[]{ColumnSnapshotGenerator.class},
                generator.replaces());
    }

    @Test
    void snapshotObjectWorksWithGenericDatabaseSnapshotMock() throws Exception {
        DatabaseSnapshot genericSnapshot = mock(DatabaseSnapshot.class);
        when(genericSnapshot.getDatabase()).thenReturn(database);
        when(genericSnapshot.getScratchData(anyString())).thenReturn(null);

        Column result = (Column) generator.snapshotObject(exampleColumn("t", "c"), genericSnapshot);

        assertNotNull(result);
    }
}
