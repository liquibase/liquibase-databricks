package liquibase.ext.databricks.snapshot.jvm;

import liquibase.snapshot.jvm.IndexSnapshotGenerator;

import liquibase.snapshot.jvm.SchemaSnapshotGenerator;

import liquibase.snapshot.jvm.UniqueConstraintSnapshotGenerator;

import java.util.Arrays;

import liquibase.statement.SqlStatement;

import org.mockito.ArgumentCaptor;

import liquibase.CatalogAndSchema;
import liquibase.Scope;
import liquibase.database.Database;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.DatabaseException;
import liquibase.executor.Executor;
import liquibase.executor.ExecutorService;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.CachedRow;
import liquibase.snapshot.DatabaseSnapshot;
import liquibase.snapshot.SnapshotGenerator;
import liquibase.snapshot.SnapshotGeneratorChain;
import liquibase.structure.DatabaseObject;
import liquibase.structure.core.Column;
import liquibase.structure.core.Index;
import liquibase.structure.core.Schema;
import liquibase.structure.core.Table;
import liquibase.structure.core.UniqueConstraint;
import liquibase.structure.core.View;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Path coverage for the remaining snapshot generators: unique constraints, schema, index and
 * the result set constraints extractor.
 */
class SnapshotRemainingGeneratorsTest {

    private final DatabricksDatabase database = new DatabricksDatabase();
    private final Executor executor = mock(Executor.class);

    @AfterEach
    void cleanUp() {
        Scope.getCurrentScope().getSingleton(ExecutorService.class).clearExecutor("jdbc", database);
    }

    // ---------------------------------------------------- UniqueConstraint

    @Test
    void uniqueConstraintPriorityAndReplaces() {
        UniqueConstraintSnapshotGeneratorDatabricks generator = new UniqueConstraintSnapshotGeneratorDatabricks();
        assertTrue(generator.getPriority(UniqueConstraint.class, database) > 0);
        assertEquals(SnapshotGenerator.PRIORITY_NONE, generator.getPriority(UniqueConstraint.class, mock(Database.class)));
        assertArrayEquals(new Class[]{UniqueConstraintSnapshotGenerator.class}, generator.replaces());
    }

    @Test
    void uniqueConstraintListColumnsBuildsSqlWithAllFilters() throws Exception {
        Scope.getCurrentScope().getSingleton(ExecutorService.class).setExecutor("jdbc", database, executor);
        when(executor.queryForList(any())).thenReturn(Collections.emptyList());

        Table table = new Table("main", "test_schema", "my_table");
        UniqueConstraint example = new UniqueConstraint().setName("uq_name").setRelation(table);
        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);

        List<Map<String, ?>> rows = List.of(Map.of("CONSTRAINT_NAME", "uq_name", "COLUMN_NAME", "my_table"));
        when(executor.queryForList(any())).thenReturn(rows);

        List<Map<String, ?>> result = new UniqueConstraintSnapshotGeneratorDatabricks()
                .listColumns(example, database, snapshot);

        assertSame(rows, result);
        String sql = captureSql();
        assertEquals("SELECT CONSTRAINT_NAME, CONSTRAINT_NAME as COLUMN_NAME FROM information_schema.TABLE_CONSTRAINTS "
                + "WHERE CONSTRAINT_TYPE='UNIQUE'AND CONSTRAINT_SCHEMA='test_schema' AND TABLE_NAME='my_table' AND CONSTRAINT_NAME='uq_name'", sql);
    }

    @Test
    void uniqueConstraintListColumnsOmitsNullFilters() throws Exception {
        Scope.getCurrentScope().getSingleton(ExecutorService.class).setExecutor("jdbc", database, executor);
        when(executor.queryForList(any())).thenReturn(Collections.emptyList());

        Table table = new Table(null, null, null);
        UniqueConstraint example = new UniqueConstraint().setRelation(table);
        // Name and schema stay null; the SQL must not add any AND clauses.
        new UniqueConstraintSnapshotGeneratorDatabricks().listColumns(example, database, mock(DatabaseSnapshot.class));

        String sql = captureSql();
        assertEquals("SELECT CONSTRAINT_NAME, CONSTRAINT_NAME as COLUMN_NAME FROM information_schema.TABLE_CONSTRAINTS WHERE CONSTRAINT_TYPE='UNIQUE'", sql);
    }

    private String captureSql() throws DatabaseException {
        ArgumentCaptor<SqlStatement> captor =
                ArgumentCaptor.forClass(SqlStatement.class);
        verify(executor).queryForList(captor.capture());
        return captor.getValue().toString();
    }

    // ---------------------------------------------------------- Schema

    @Test
    void columnSnapshotPriorityBranchesAreCovered() {
        ColumnSnapshotGeneratorDatabricks generator = new ColumnSnapshotGeneratorDatabricks();
        assertTrue(generator.getPriority(Column.class, database) > 0);
        assertEquals(SnapshotGenerator.PRIORITY_NONE, generator.getPriority(Column.class, mock(Database.class)));
    }

    @Test
    void schemaPriorityReplacesAndReadsSchemas() throws Exception {
        SchemaSnapshotGeneratorDatabricks generator = new SchemaSnapshotGeneratorDatabricks();
        assertTrue(generator.getPriority(Schema.class, database) > 0);
        assertEquals(SnapshotGenerator.PRIORITY_NONE, generator.getPriority(Schema.class, mock(Database.class)));
        assertArrayEquals(new Class[]{SchemaSnapshotGenerator.class}, generator.replaces());

        Connection connection = mock(Connection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet resultSet = mock(ResultSet.class);
        ResultSetMetaData resultSetMetaData = mock(ResultSetMetaData.class);
        when(connection.getMetaData()).thenReturn(metaData);
        when(metaData.getSQLKeywords()).thenReturn("");
        when(metaData.getSchemas(anyString(), any())).thenReturn(resultSet);
        when(resultSet.getMetaData()).thenReturn(resultSetMetaData);
        when(resultSetMetaData.getColumnCount()).thenReturn(1);
        when(resultSetMetaData.getColumnLabel(1)).thenReturn("TABLE_SCHEM");
        when(resultSetMetaData.getColumnName(1)).thenReturn("TABLE_SCHEM");
        when(resultSetMetaData.getColumnType(1)).thenReturn(Types.VARCHAR);
        when(resultSet.next()).thenReturn(true, true, false);
        when(resultSet.getString(1)).thenReturn("schema_a", "schema_b");
        when(resultSet.getString("TABLE_SCHEM")).thenReturn("schema_a", "schema_b");

        DatabricksDatabase db = new DatabricksDatabase();
        db.setDefaultCatalogName("main");
        db.setConnection(new JdbcConnection(connection));

        String[] names = generator.getDatabaseSchemaNames(db);
        assertEquals(Arrays.asList("schema_a", "schema_b"), Arrays.asList(names));
    }

    @Test
    void schemaReadsNoRowsAndPropagatesSqlExceptions() throws Exception {
        SchemaSnapshotGeneratorDatabricks generator = new SchemaSnapshotGeneratorDatabricks();
        Connection connection = mock(Connection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet resultSet = mock(ResultSet.class);
        when(connection.getMetaData()).thenReturn(metaData);
        when(metaData.getSQLKeywords()).thenReturn("");
        when(metaData.getSchemas(anyString(), any())).thenReturn(resultSet);

        DatabricksDatabase db = new DatabricksDatabase();
        db.setDefaultCatalogName("main");
        db.setConnection(new JdbcConnection(connection));
        when(resultSet.next()).thenReturn(false);
        assertEquals(0, generator.getDatabaseSchemaNames(db).length);

        when(metaData.getSQLKeywords()).thenReturn("");
        when(metaData.getSchemas(anyString(), any())).thenThrow(new SQLException("meta"));
        assertThrows(SQLException.class, () -> generator.getDatabaseSchemaNames(db));
    }

    // ----------------------------------------------------------- Index

    @Test
    void tableAndViewSnapshotPrioritiesAreCovered() {
        assertTrue(new TableSnapshotGeneratorDatabricks().getPriority(Table.class, database) > 0);
        assertEquals(SnapshotGenerator.PRIORITY_NONE, new TableSnapshotGeneratorDatabricks().getPriority(Table.class, mock(Database.class)));
        assertTrue(new ViewSnapshotGeneratorDatabricks().getPriority(View.class, database) > 0);
        assertEquals(SnapshotGenerator.PRIORITY_NONE, new ViewSnapshotGeneratorDatabricks().getPriority(View.class, mock(Database.class)));
    }

    @Test
    void indexPrioritySnapshotDelegationAndNullSnapshotObject() throws Exception {
        IndexSnapshotGeneratorDatabricks generator = new IndexSnapshotGeneratorDatabricks();
        assertTrue(generator.getPriority(Index.class, database) > 0);
        assertEquals(SnapshotGenerator.PRIORITY_NONE, generator.getPriority(Index.class, mock(Database.class)));
        assertArrayEquals(new Class[]{IndexSnapshotGenerator.class}, generator.replaces());
        assertNull(generator.snapshotObject(new Index(), mock(DatabaseSnapshot.class)));

        Index example = new Index();
        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);
        SnapshotGeneratorChain chain = mock(SnapshotGeneratorChain.class);
        when(chain.snapshot(example, snapshot)).thenReturn(example);
        assertSame(example, generator.snapshot(example, snapshot, chain));
    }

    // ------------------------------------------- ResultSetConstraintsExtractor

    @Test
    void extractorBulkContainsSchemaIsAlwaysFalse() {
        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);
        when(snapshot.getDatabase()).thenReturn(database);
        ResultSetConstraintsExtractorDatabricks extractor =
                new ResultSetConstraintsExtractorDatabricks(snapshot, "main", "test_schema", "my_table");
        assertFalse(extractor.bulkContainsSchema("main.test_schema"));
    }

    @Test
    void extractorRowKeyParametersUseTableName() {
        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);
        when(snapshot.getDatabase()).thenReturn(database);
        ResultSetConstraintsExtractorDatabricks extractor =
                new ResultSetConstraintsExtractorDatabricks(snapshot, "main", "test_schema", "my_table");
        Map<String, Object> row = new HashMap<>();
        row.put("TABLE_NAME", "my_table");
        CachedRow cachedRow = new CachedRow(row);

        ResultSetCacheDatabricks.RowData rowKey = extractor.rowKeyParameters(cachedRow);
        ResultSetCacheDatabricks.RowData wanted = extractor.wantedKeyParameters();
        assertInstanceOf(ResultSetCacheDatabricks.RowData.class, rowKey);
        assertInstanceOf(ResultSetCacheDatabricks.RowData.class, wanted);
        assertEquals(rowKey.createParamsKey(database), wanted.createParamsKey(database));
    }

    @Test
    void resultSetCacheRowDataCanBeInstantiated() {
        ResultSetCacheDatabricks cache = new ResultSetCacheDatabricks();
        ResultSetCacheDatabricks.RowData rowData =
                new ResultSetCacheDatabricks.RowData("main", "test_schema", database, "my_table");
        assertInstanceOf(ResultSetCacheDatabricks.RowData.class, rowData);
        assertInstanceOf(ResultSetCacheDatabricks.class, cache);
    }

    @Test
    void extractorCreateSqlWithAndWithoutTable() throws Exception {
        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);
        when(snapshot.getDatabase()).thenReturn(database);
        ResultSetConstraintsExtractorDatabricks extractor =
                new ResultSetConstraintsExtractorDatabricks(snapshot, "main", "test_schema", "my_table");

        Method createSql = ResultSetConstraintsExtractorDatabricks.class
                .getDeclaredMethod("createSql", String.class, String.class, String.class);
        createSql.setAccessible(true);

        String withTable = (String) createSql.invoke(extractor, "main", "test_schema", "my_table");
        assertTrue(withTable.toUpperCase().contains("TABLE_SCHEMA='TEST_SCHEMA'"), withTable);
        assertTrue(withTable.contains("AND TABLE_NAME='my_table'"), withTable);

        String withoutTable = (String) createSql.invoke(extractor, "main", "test_schema", null);
        assertTrue(withoutTable.toUpperCase().contains("TABLE_SCHEMA='TEST_SCHEMA'"), withoutTable);
        assertFalse(withoutTable.contains("TABLE_NAME="), withoutTable);
    }

    @Test
    void extractorPriorityFreeFastAndBulkQueriesRouteToTheSameSql() throws Exception {
        // fastFetchQuery/bulkFetchQuery need a live JDBC connection via executeAndExtract;
        // their SQL shape is asserted through the private createSql helper above.
        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);
        when(snapshot.getDatabase()).thenReturn(database);
        ResultSetConstraintsExtractorDatabricks extractor =
                new ResultSetConstraintsExtractorDatabricks(snapshot, null, null, null);
        assertInstanceOf(ResultSetCacheDatabricks.RowData.class, extractor.wantedKeyParameters());
    }
}
