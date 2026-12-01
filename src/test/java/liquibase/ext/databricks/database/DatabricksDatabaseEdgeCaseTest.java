package liquibase.ext.databricks.database;

import liquibase.database.DatabaseConnection;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.DatabaseException;
import liquibase.exception.UnexpectedLiquibaseException;
import liquibase.statement.core.RawCallStatement;
import liquibase.structure.core.Catalog;
import liquibase.structure.core.Column;
import liquibase.structure.core.Schema;
import liquibase.structure.core.Table;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Branch / execution-path coverage for {@link DatabricksDatabase}: catalog &amp; schema detection
 * (session metadata vs. SQL vs. URL fallback), auto-increment clause building, quoting,
 * support flags, connection wrapping, {@code checkDatabaseConnection} and string escaping.
 *
 * <p>No database or network connection is ever opened; every JDBC collaborator is a Mockito mock.</p>
 */
class DatabricksDatabaseEdgeCaseTest {

    // ------------------------------------------------------------------ helpers

    private static DatabricksDatabase withConnection(DatabaseConnection connection) {
        return new DatabricksDatabase() {
            @Override
            public DatabaseConnection getConnection() {
                return connection;
            }
        };
    }

    private static DatabricksDatabase withCheckInputs(DatabricksConnection connection,
                                                      String catalog,
                                                      String schema) {
        return new DatabricksDatabase() {
            @Override
            public DatabaseConnection getConnection() {
                return connection;
            }

            @Override
            protected String getConnectionCatalogName() {
                return catalog;
            }

            @Override
            protected String getConnectionSchemaName() {
                return schema;
            }
        };
    }

    private static ResultSet resultSet() {
        return mock(ResultSet.class);
    }

    /** Mocks the statement/result-set pair used by the schema / catalog session queries. */
    private static ResultSet queryResult(DatabricksConnection connection, String sql, ResultSet rs) throws Exception {
        Statement statement = mock(Statement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery(sql)).thenReturn(rs);
        return rs;
    }

    // ------------------------------------------------- constructor / constants

    @Test
    void constructorSetsDatabricksDefaults() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("current_timestamp()", db.getCurrentDateTimeFunction());
        assertEquals(Integer.valueOf(443), db.getDefaultPort());
        assertEquals(5, db.getPriority()); // PrioritizedService.PRIORITY_DATABASE
        assertEquals("databricks", db.getShortName());
        assertEquals("databricks", db.getDefaultDatabaseProductName());
        assertEquals("information_schema", db.getSystemSchema());
        assertTrue(db.getSystemViews().isEmpty());
        assertTrue(db.supportsAutoIncrement());
        assertTrue(db.isReservedWord("SELECT"));
        assertTrue(db.isReservedWord("select"));
        assertFalse(db.isReservedWord("definitely-not-a-reserved-word"));
    }

    @Test
    void getSystemViewsReturnsAMutableLiveSet() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertTrue(db.getSystemViews().isEmpty());
        assertDoesNotThrow(() -> db.getSystemViews().add("temp_view"));
        assertTrue(db.getSystemViews().contains("temp_view"));
        db.getSystemViews().remove("temp_view");
        assertTrue(db.getSystemViews().isEmpty());
    }

    @Test
    void systemSchemaSetterCanOverrideDefault() {
        DatabricksDatabase db = new DatabricksDatabase();
        db.setSystemSchema("custom_schema");
        assertEquals("custom_schema", db.getSystemSchema());
    }

    @Test
    void databaseChangeLogTableNamesAreLowerCased() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("databasechangelog", db.getDatabaseChangeLogTableName());
        assertEquals("databasechangeloglock", db.getDatabaseChangeLogLockTableName());

        db.setDatabaseChangeLogTableName("MyChangeLog");
        db.setDatabaseChangeLogLockTableName("MyLock");
        assertEquals("mychangelog", db.getDatabaseChangeLogTableName());
        assertEquals("mylock", db.getDatabaseChangeLogLockTableName());
    }

    // ------------------------------------------------------- support-flag paths

    @Test
    void supportFlagsMatchDatabricksCapabilities() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertTrue(db.supportsInitiallyDeferrableColumns());
        assertFalse(db.supportsDropTableCascadeConstraints());
        assertTrue(db.supportsCatalogInObjectName(Table.class));
        assertTrue(db.supportsCatalogInObjectName(Column.class));
        assertTrue(db.supportsCatalogInObjectName(null));
        assertFalse(db.supportsTablespaces());
        assertFalse(db.supportsSequences());
        assertTrue(db.supportsDatabaseChangeLogHistory());
    }

    @Test
    void isCorrectDatabaseImplementationAcceptsAllKnownProductNames() throws Exception {
        DatabricksDatabase db = new DatabricksDatabase();
        for (String product : new String[]{"Databricks", "databricks", "DATABRICKS",
                "SparkSQL", "sparksql", "SPARKSQL", "Spark", "spark"}) {
            DatabaseConnection conn = mock(DatabaseConnection.class);
            when(conn.getDatabaseProductName()).thenReturn(product);
            assertTrue(db.isCorrectDatabaseImplementation(conn), "expected true for " + product);
        }
    }

    @Test
    void isCorrectDatabaseImplementationRejectsOtherProductNames() throws Exception {
        DatabricksDatabase db = new DatabricksDatabase();
        for (String product : new String[]{"", "oracle", "mysql", "databricksx",
                "spark ", "xdatabricks", "sparkling"}) {
            DatabaseConnection conn = mock(DatabaseConnection.class);
            when(conn.getDatabaseProductName()).thenReturn(product);
            assertFalse(db.isCorrectDatabaseImplementation(conn), "expected false for " + product);
        }
    }

    @Test
    void isCorrectDatabaseImplementationNullProductNameIsFalse() throws Exception {
        DatabricksDatabase db = new DatabricksDatabase();
        DatabaseConnection conn = mock(DatabaseConnection.class);
        when(conn.getDatabaseProductName()).thenReturn(null);
        assertFalse(db.isCorrectDatabaseImplementation(conn));
    }

    @Test
    void isCorrectDatabaseImplementationPropagatesDatabaseException() {
        DatabricksDatabase db = new DatabricksDatabase();
        DatabaseConnection conn = mock(DatabaseConnection.class);
        DatabaseException boom = new DatabaseException("metadata unavailable");
        try {
            when(conn.getDatabaseProductName()).thenThrow(boom);
        } catch (DatabaseException e) {
            throw new AssertionError("unreachable", e);
        }
        DatabaseException thrown = assertThrows(DatabaseException.class,
                () -> db.isCorrectDatabaseImplementation(conn));
        assertSame(boom, thrown);
    }

    @Test
    void defaultDriverRecognizesDatabricksAndSparkPrefixes() {
        DatabricksDatabase db = new DatabricksDatabase();
        String driver = "com.databricks.client.jdbc.Driver";
        assertEquals(driver, db.getDefaultDriver("jdbc:databricks://host:443"));
        assertEquals(driver, db.getDefaultDriver("jdbc:databricks"));
        assertEquals(driver, db.getDefaultDriver("jdbc:spark://host:443"));
        assertEquals(driver, db.getDefaultDriver("jdbc:spark"));
        assertEquals(driver, db.getDefaultDriver("jdbc:sparky://host"));
        assertNull(db.getDefaultDriver("jdbc:mysql://host"));
        assertNull(db.getDefaultDriver("jdbc:JDBC:databricks://host")); // prefix check is case-sensitive
        assertNull(db.getDefaultDriver("jdbc:databrick://host"));
        assertNull(db.getDefaultDriver(""));
    }

    @Test
    void defaultDriverNpeForNullUrl() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertThrows(NullPointerException.class, () -> db.getDefaultDriver(null));
    }

    // ------------------------------------------------------------- quoting paths

    @Test
    void quotingCharactersUseBackticksAndDoubleBacktickEscape() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("`", db.getQuotingStartCharacter());
        assertEquals("`", db.getQuotingEndCharacter());
        assertEquals("``", db.getQuotingEndReplacement());
    }

    @Test
    void quoteObjectWrapsAndDoublesEmbeddedBackticks() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("`abc`", db.quoteObject("abc", Table.class));
        assertEquals("`a``b`", db.quoteObject("a`b", Table.class));
        assertEquals("`a``b``c`", db.quoteObject("a`b`c", Table.class));
        assertNull(db.quoteObject(null, Table.class));
    }

    @Test
    void escapeObjectNameQuotesReservedWordsAndLeavesPlainNamesAlone() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("`select`", db.escapeObjectName("select", Table.class));
        assertEquals("plain_table", db.escapeObjectName("plain_table", Table.class));
        assertNull(db.escapeObjectName(null, Table.class));
    }

    // ------------------------------------------------- explicit schema / catalog

    @Test
    void defaultSchemaAndCatalogSettersKeepExplicitCase() {
        DatabricksDatabase db = new DatabricksDatabase();
        db.setDefaultSchemaName("MySchema");
        db.setDefaultCatalogName("MyCatalog");
        assertEquals("MySchema", db.getDefaultSchemaName());
        assertEquals("MyCatalog", db.getDefaultCatalogName());
    }

    @Test
    void defaultSchemaAndCatalogSettersAcceptNull() {
        DatabricksDatabase db = new DatabricksDatabase();
        db.setDefaultSchemaName("MySchema");
        db.setDefaultCatalogName("MyCatalog");
        db.setDefaultSchemaName(null);
        db.setDefaultCatalogName(null);
        assertNull(db.getDefaultSchemaName());
        assertNull(db.getDefaultCatalogName());
    }

    // ------------------------------------------------------ auto-increment clause

    @Test
    void autoIncrementClauseUsesDefaultsForNullArguments() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1)",
                db.getAutoIncrementClause(null, null, null, null));
    }

    @Test
    void autoIncrementClauseUsesExplicitStartAndIncrement() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 5)",
                db.getAutoIncrementClause(BigInteger.TEN, BigInteger.valueOf(5), "ALWAYS", Boolean.TRUE));
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 1)",
                db.getAutoIncrementClause(BigInteger.ONE, BigInteger.ONE, null, null));
    }

    @Test
    void autoIncrementClauseUsesDefaultForOnlyMissingStartOrIncrement() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (START WITH 5 INCREMENT BY 1)",
                db.getAutoIncrementClause(BigInteger.valueOf(5), null, null, null));
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (START WITH 1 INCREMENT BY 2)",
                db.getAutoIncrementClause(null, BigInteger.valueOf(2), null, null));
    }

    @Test
    void autoIncrementGeneratorsAlwaysReturnTrueForDatabricks() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertTrue(db.generateAutoIncrementStartWith(null));
        assertTrue(db.generateAutoIncrementStartWith(BigInteger.ONE));
        assertTrue(db.generateAutoIncrementStartWith(BigInteger.TEN));
        assertTrue(db.generateAutoIncrementBy(null));
        assertTrue(db.generateAutoIncrementBy(BigInteger.ONE));
        assertTrue(db.generateAutoIncrementBy(BigInteger.TEN));
    }

    @Test
    void autoIncrementClauseIsEmptyWhenAutoIncrementIsNotSupported() {
        DatabricksDatabase db = new DatabricksDatabase() {
            @Override
            public boolean supportsAutoIncrement() {
                return false;
            }
        };
        assertEquals("", db.getAutoIncrementClause(BigInteger.ONE, BigInteger.ONE, null, null));
    }

    @Test
    void autoIncrementClauseStartOnlyAndIncrementOnlyBranches() {
        DatabricksDatabase startOnly = new DatabricksDatabase() {
            @Override
            public boolean generateAutoIncrementBy(BigInteger incrementBy) {
                return false;
            }
        };
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (START WITH 7)",
                startOnly.getAutoIncrementClause(BigInteger.valueOf(7), BigInteger.valueOf(3), null, null));

        DatabricksDatabase incrementOnly = new DatabricksDatabase() {
            @Override
            public boolean generateAutoIncrementStartWith(BigInteger startWith) {
                return false;
            }
        };
        assertEquals("GENERATED BY DEFAULT AS IDENTITY (INCREMENT BY 3)",
                incrementOnly.getAutoIncrementClause(BigInteger.valueOf(7), BigInteger.valueOf(3), null, null));

        DatabricksDatabase neither = new DatabricksDatabase() {
            @Override
            public boolean generateAutoIncrementStartWith(BigInteger startWith) {
                return false;
            }

            @Override
            public boolean generateAutoIncrementBy(BigInteger incrementBy) {
                return false;
            }
        };
        assertEquals("GENERATED BY DEFAULT AS IDENTITY",
                neither.getAutoIncrementClause(BigInteger.ONE, BigInteger.ONE, null, null));
    }

    // --------------------------------------- getConnectionSchemaNameCallStatement

    @Test
    void connectionSchemaNameCallStatementIsCurrentSchemaQuery() {
        DatabricksDatabase db = new DatabricksDatabase();
        RawCallStatement statement = (RawCallStatement) db.getConnectionSchemaNameCallStatement();
        assertEquals("select current_schema()", statement.getSql());
    }

    // -------------------------------------------------- getConnectionSchemaName

    @Test
    void getConnectionSchemaNameReturnsNullWithoutConnection() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertNull(db.getConnectionSchemaName());
    }

    @Test
    void getConnectionSchemaNameUsesSessionQueryFirst() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        ResultSet rs = queryResult(conn, "SELECT CURRENT_SCHEMA()", resultSet());
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn("session_schema");

        DatabricksDatabase db = withConnection(conn);
        assertEquals("session_schema", db.getConnectionSchemaName());
    }

    @Test
    void getConnectionSchemaNameReturnsValueEvenWhenNextIsFalse() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        ResultSet rs = queryResult(conn, "SELECT CURRENT_SCHEMA()", resultSet());
        when(rs.next()).thenReturn(false);
        when(rs.getString(1)).thenReturn("unexpected_schema");

        DatabricksDatabase db = withConnection(conn);
        // Production code never checks ResultSet.next(), so it returns the column value anyway.
        assertEquals("unexpected_schema", db.getConnectionSchemaName());
    }

    @Test
    void getConnectionSchemaNameFallsBackToUrlWhenSqlFails() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenReturn("jdbc:databricks://host:443;ConnSchema=url_schema;httpPath=x");

        DatabricksDatabase db = withConnection(conn);
        assertEquals("url_schema", db.getConnectionSchemaName());
        verify(conn).getURL();
    }

    @Test
    void getConnectionSchemaNameUsesDefaultSchemaWhenUrlHasNoConnSchema() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenReturn("jdbc:databricks://host:443;httpPath=x");

        DatabricksDatabase db = withConnection(conn);
        db.setDefaultSchemaName("fallback_schema");
        assertEquals("fallback_schema", db.getConnectionSchemaName());
    }

    @Test
    void getConnectionSchemaNameReturnsNullWhenUrlIsNull() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenReturn(null);

        DatabricksDatabase db = withConnection(conn);
        db.setDefaultSchemaName("fallback_schema");
        // getUrlParamValue(null, ...) explicitly returns null and does not use the default.
        assertNull(db.getConnectionSchemaName());
    }

    @Test
    void getConnectionSchemaNameReturnsNullWhenUrlLookupThrows() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenThrow(new UnexpectedLiquibaseException("url unavailable"));

        DatabricksDatabase db = withConnection(conn);
        assertNull(db.getConnectionSchemaName());
    }

    @Test
    void getConnectionSchemaNameHandlesNonDatabricksConnectionViaUrlFallback() throws Exception {
        DatabaseConnection conn = mock(DatabaseConnection.class);
        when(conn.getURL()).thenReturn("jdbc:databricks://host:443;ConnSchema=cast_fallback");

        DatabricksDatabase db = withConnection(conn);
        // First try performs an unchecked cast to DatabricksConnection and fails; the URL path is used.
        assertEquals("cast_fallback", db.getConnectionSchemaName());
    }

    // ------------------------------------------------- getConnectionCatalogName

    @Test
    void getConnectionCatalogNameReturnsNullWithoutConnection() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertNull(db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameUsesJdbcCatalogFirst() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenReturn("jdbc_catalog");

        DatabricksDatabase db = withConnection(conn);
        assertEquals("jdbc_catalog", db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameReturnsNullWhenJdbcCatalogIsNullWithoutFallback() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenReturn(null);

        DatabricksDatabase db = withConnection(conn);
        // No exception is raised, so the SQL / URL fallback is never attempted.
        assertNull(db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameFallsBackToSessionQueryWhenCatalogFails() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenThrow(new DatabaseException("catalog unavailable"));
        ResultSet rs = queryResult(conn, "SELECT CURRENT_CATALOG()", resultSet());
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn("session_catalog");

        DatabricksDatabase db = withConnection(conn);
        assertEquals("session_catalog", db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameFallsBackToUrlWhenSessionQueryFails() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenThrow(new DatabaseException("catalog unavailable"));
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenReturn("jdbc:databricks://host:443;ConnCatalog=url_catalog;httpPath=x");

        DatabricksDatabase db = withConnection(conn);
        assertEquals("url_catalog", db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameUsesDefaultCatalogWhenUrlHasNoConnCatalog() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenThrow(new DatabaseException("catalog unavailable"));
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenReturn("jdbc:databricks://host:443;httpPath=x");

        DatabricksDatabase db = withConnection(conn);
        db.setDefaultCatalogName("fallback_catalog");
        assertEquals("fallback_catalog", db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameReturnsNullWhenUrlIsNullOrLookupThrows() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenThrow(new DatabaseException("catalog unavailable"));
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenReturn(null);

        DatabricksDatabase db = withConnection(conn);
        db.setDefaultCatalogName("fallback_catalog");
        assertNull(db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameReturnsNullWhenUrlLookupThrows() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenThrow(new DatabaseException("catalog unavailable"));
        when(conn.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(conn.getURL()).thenThrow(new UnexpectedLiquibaseException("url unavailable"));

        DatabricksDatabase db = withConnection(conn);
        assertNull(db.getConnectionCatalogName());
    }

    @Test
    void getConnectionCatalogNameReturnsValueEvenWhenNextIsFalse() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        when(conn.getCatalog()).thenThrow(new DatabaseException("catalog unavailable"));
        ResultSet rs = queryResult(conn, "SELECT CURRENT_CATALOG()", resultSet());
        when(rs.next()).thenReturn(false);
        when(rs.getString(1)).thenReturn("unexpected_catalog");

        DatabricksDatabase db = withConnection(conn);
        assertEquals("unexpected_catalog", db.getConnectionCatalogName());
    }

    // ----------------------------------------------------------- setConnection

    @Test
    void setConnectionWrapsJdbcConnectionInDatabricksConnection() throws Exception {
        Connection sqlConnection = mock(Connection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        when(sqlConnection.getMetaData()).thenReturn(metaData);
        when(metaData.getUserName()).thenReturn("user");
        when(metaData.getURL()).thenReturn("jdbc:databricks://host:443");
        when(metaData.getSQLKeywords()).thenReturn("");

        JdbcConnection original = new JdbcConnection(sqlConnection);
        DatabricksDatabase db = new DatabricksDatabase();
        db.setConnection(original);

        assertInstanceOf(DatabricksConnection.class, db.getConnection());
        assertNotSame(original, db.getConnection());
        assertSame(sqlConnection, ((DatabricksConnection) db.getConnection()).getWrappedConnection());
    }

    @Test
    void setConnectionKeepsNonJdbcConnectionAsIs() throws Exception {
        DatabaseConnection external = mock(DatabaseConnection.class);
        when(external.getConnectionUserName()).thenReturn("user");
        when(external.getURL()).thenReturn("jdbc:databricks://host:443");
        when(external.getAutoCommit()).thenReturn(false);

        DatabricksDatabase db = new DatabricksDatabase();
        db.setConnection(external);

        assertSame(external, db.getConnection());
        verify(external).attached(db);
    }

    // -------------------------------------------------- checkDatabaseConnection

    @Test
    void checkDatabaseConnectionSucceedsWhenSchemaIsReturnedByMetadata() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet();
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenReturn("schema");

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        assertDoesNotThrow(db::checkDatabaseConnection);
        verify(metaData).getSchemas("catalog", "schema");
    }

    @Test
    void checkDatabaseConnectionFindsMatchingSchemaAfterEarlierRows() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet();
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(rs);
        when(rs.next()).thenReturn(true, true, false);
        when(rs.getString(1)).thenReturn("other", "schema");

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        assertDoesNotThrow(db::checkDatabaseConnection);
    }

    @Test
    void checkDatabaseConnectionThrowsWhenNoSchemaMatches() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet();
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn("other");

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        DatabaseException thrown = assertThrows(DatabaseException.class, db::checkDatabaseConnection);
        assertEquals("Please specify existing schema and catalog in connection url. "
                + "Current connection points to 'catalog.schema'", thrown.getMessage());
    }

    @Test
    void checkDatabaseConnectionSwallowsSqlExceptionFromGetSchemas() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenThrow(new SQLException("getSchemas failed"));

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        assertDoesNotThrow(db::checkDatabaseConnection);
    }

    @Test
    void checkDatabaseConnectionSwallowsSqlExceptionFromNext() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet();
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(rs);
        when(rs.next()).thenThrow(new SQLException("next failed"));

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        assertDoesNotThrow(db::checkDatabaseConnection);
    }

    @Test
    void checkDatabaseConnectionSwallowsSqlExceptionFromGetString() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet();
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(rs);
        when(rs.next()).thenReturn(true);
        when(rs.getString(1)).thenThrow(new SQLException("getString failed"));

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        assertDoesNotThrow(db::checkDatabaseConnection);
    }

    @Test
    void checkDatabaseConnectionPropagatesNonSqlDatabaseException() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseException boom = new DatabaseException("metadata failed");
        when(conn.getMetaData()).thenThrow(boom);

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        DatabaseException thrown = assertThrows(DatabaseException.class, db::checkDatabaseConnection);
        assertSame(boom, thrown);
    }

    @Test
    void checkDatabaseConnectionHandlesNullMetadataSchemaName() throws Exception {
        DatabricksConnection conn = mock(DatabricksConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        ResultSet rs = resultSet();
        when(conn.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(rs);
        when(rs.next()).thenReturn(true, false);
        when(rs.getString(1)).thenReturn(null);

        DatabricksDatabase db = withCheckInputs(conn, "catalog", "schema");
        DatabaseException exception = assertThrows(DatabaseException.class, db::checkDatabaseConnection);
        assertTrue(exception.getMessage().contains("catalog.schema"));
    }

    // ---------------------------------------------------- escapeStringForDatabase

    @Test
    void escapeStringForDatabaseOnlyEscapesUnescapedSingleQuotes() {
        DatabricksDatabase db = new DatabricksDatabase();
        assertNull(db.escapeStringForDatabase(null));
        assertEquals("", db.escapeStringForDatabase(""));
        assertEquals("plain text", db.escapeStringForDatabase("plain text"));
        assertEquals("it\\'s", db.escapeStringForDatabase("it's"));
        assertEquals("\\'\\'", db.escapeStringForDatabase("''"));
        assertEquals("\\'start and end\\'", db.escapeStringForDatabase("'start and end'"));
        assertEquals("already \\'escaped\\'", db.escapeStringForDatabase("already \\'escaped\\'"));
        assertEquals("double \\\\'escaped\\'", db.escapeStringForDatabase("double \\\\'escaped\\'"));
        assertEquals("quote \" mixed", db.escapeStringForDatabase("quote \" mixed"));
    }
}
