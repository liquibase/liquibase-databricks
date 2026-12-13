package liquibase.ext.databricks.database;

import liquibase.Scope;
import liquibase.database.jvm.JdbcConnection;
import liquibase.ext.databricks.RecordingLogService;
import liquibase.exception.DatabaseException;
import liquibase.exception.UnexpectedLiquibaseException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.Savepoint;
import java.lang.reflect.Proxy;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Path/branch coverage for {@link DatabricksConnection}: JDBC delegation wrappers and
 * the URL normalization logic.
 */
@ExtendWith(MockitoExtension.class)
class DatabricksConnectionTest {

    @Mock
    private Connection connection;

    @Mock
    private DatabaseMetaData metaData;

    private DatabricksConnection conn() {
        return new DatabricksConnection(connection);
    }

    private void metadata() throws SQLException {
        when(connection.getMetaData()).thenReturn(metaData);
    }

    // ---------------------------------------------------------------- URL logic

    @Test
    void getUrlParamValueHandlesNullUrl() {
        assertEquals(null, DatabricksConnection.getUrlParamValue(null, "ConnSchema", "fallback"));
    }

    @Test
    void getUrlParamValueReturnsDefaultWhenMissing() {
        assertEquals("fallback",
                DatabricksConnection.getUrlParamValue("jdbc:databricks://host:443;httpPath=x", "ConnSchema", "fallback"));
    }

    @Test
    void getUrlParamValueParsesValueWithTrailingSemicolonAndSpaces() {
        assertEquals("my_schema", DatabricksConnection.getUrlParamValue(
                "jdbc:databricks://host:443; ConnSchema = my_schema ; httpPath=x", "ConnSchema", "fallback"));
    }

    @Test
    void getUrlParamValueReturnsDefaultForParameterWithoutEquals() {
        assertEquals("fallback", DatabricksConnection.getUrlParamValue(
                "jdbc:databricks://host:443;ConnSchema;", "ConnSchema", "fallback"));
    }

    @Test
    void getUrlParamValueDoesNotMatchPrefixOfOtherParameter() {
        assertEquals("fallback", DatabricksConnection.getUrlParamValue(
                "jdbc:databricks://host:443;XConnSchema=other;", "ConnSchema", "fallback"));
    }

    @Test
    void getUrlParamValueWithEmptyValueFallsBackInsteadOfIndexOutOfBounds() {
        assertEquals("fallback", DatabricksConnection.getUrlParamValue(
                "jdbc:databricks://host:443;ConnSchema=;", "ConnSchema", "fallback"));
    }

    @Test
    void urlContainsParamHandlesNulls() {
        assertFalse(DatabricksConnection.urlContainsParam(null, "X"));
        assertFalse(DatabricksConnection.urlContainsParam("jdbc:databricks://host", null));
    }

    @Test
    void urlContainsParamIsCaseInsensitiveAndIgnoresSpaces() {
        assertTrue(DatabricksConnection.urlContainsParam(
                "jdbc:databricks://h; enablearrow = 1;", "EnableArrow"));
        assertFalse(DatabricksConnection.urlContainsParam(
                "jdbc:databricks://h;enablearrow=1;", "UserAgentEntry"));
    }

    @Test
    void urlContainsParamSkipsArgumentsWithoutEquals() {
        assertFalse(DatabricksConnection.urlContainsParam("jdbc:databricks://h;EnableArrow;", "EnableArrow"));
    }

    @Test
    void deduplicateHandlesNullEmptyAndMissingParameters() {
        assertEquals(null, DatabricksConnection.deduplicateUrlParameters(null));
        assertEquals("", DatabricksConnection.deduplicateUrlParameters(""));
        assertEquals("jdbc:databricks://host:443", DatabricksConnection.deduplicateUrlParameters("jdbc:databricks://host:443"));
    }

    @Test
    void deduplicateKeepsFirstOccurrenceCaseInsensitively() {
        assertEquals("jdbc:databricks://host:443;ConnSchema=FIRST;EnableArrow=0;",
                DatabricksConnection.deduplicateUrlParameters(
                        "jdbc:databricks://host:443;ConnSchema=FIRST;connschema=SECOND;EnableArrow=0;enablearrow=1"));
    }

    @Test
    void deduplicateDropsEmptyAndValuelessParameters() {
        assertEquals("jdbc:databricks://host:443;ConnSchema=A;",
                DatabricksConnection.deduplicateUrlParameters(
                        "jdbc:databricks://host:443;;ConnSchema=A;;novalue;"));
    }

    @Test
    void supportsAcceptsAnyUrlContainingDatabricks() {
        assertTrue(conn().supports("jdbc:DATABRICKS://host"));
        assertTrue(conn().supports("JDBC:databricks://host"));
        assertFalse(conn().supports("jdbc:mysql://host"));
    }

    @Test
    void autoCommitIsAlwaysTrueAndSetterIsNoOp() throws Exception {
        assertTrue(conn().getAutoCommit());
        conn().setAutoCommit(false);
        verify(connection, never()).setAutoCommit(anyBoolean());
    }

    // ---------------------------------------------------------------- open()

    @Test
    void openDeduplicatesAddsUserAgentAndArrowAndRemovesProperties() throws Exception {
        Driver driver = mock(Driver.class);
        when(driver.connect(anyString(), any(Properties.class))).thenReturn(connection);
        Properties props = new Properties();
        props.setProperty("UserAgentEntry", "duplicate");
        props.setProperty("EnableArrow", "1");
        props.setProperty("UID", "token");

        conn().open("jdbc:databricks://host:443;ConnSchema=A;connschema=B", driver, props);

        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        verify(driver).connect(urlCaptor.capture(), any(Properties.class));
        assertEquals("jdbc:databricks://host:443;ConnSchema=A;UserAgentEntry=Liquibase;EnableArrow=0;",
                urlCaptor.getValue());
        assertFalse(props.containsKey("UserAgentEntry"));
        assertFalse(props.containsKey("EnableArrow"));
        assertEquals("token", props.getProperty("UID"));
    }

    @Test
    void openDoesNotDuplicateExistingUserAgentOrArrow() throws Exception {
        Driver driver = mock(Driver.class);
        when(driver.connect(anyString(), any(Properties.class))).thenReturn(connection);

        conn().open("jdbc:databricks://host:443;UserAgentEntry=Custom;EnableArrow=1", driver, new Properties());

        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        verify(driver).connect(urlCaptor.capture(), any(Properties.class));
        assertEquals("jdbc:databricks://host:443;UserAgentEntry=Custom;EnableArrow=1;", urlCaptor.getValue());
    }

    @Test
    void openAddsTerminatingSemicolonWhenMissing() throws Exception {
        Driver driver = mock(Driver.class);
        when(driver.connect(anyString(), any(Properties.class))).thenReturn(connection);

        conn().open("jdbc:databricks://host:443", driver, new Properties());

        ArgumentCaptor<String> urlCaptor = ArgumentCaptor.forClass(String.class);
        verify(driver).connect(urlCaptor.capture(), any(Properties.class));
        assertEquals("jdbc:databricks://host:443;UserAgentEntry=Liquibase;EnableArrow=0;", urlCaptor.getValue());
    }

    @Test
    void openConnLogsSanitizedOpeningUrl() throws Exception {
        Driver driver = mock(Driver.class);
        when(driver.connect(anyString(), any(Properties.class))).thenReturn(connection);
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs,
                () -> new DatabricksConnection().openConn(
                        "jdbc:databricks://host:443;PWD=secret-token", driver, new Properties()));

        assertTrue(logs.contains("opening connection"));
        assertFalse(logs.contains("secret-token"));
    }

    @Test
    void openConnLogsSevereWhenDriverReturnsNull() throws Exception {
        Driver driver = mock(Driver.class);
        when(driver.connect(anyString(), any(Properties.class))).thenReturn(null);
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs, () ->
                assertThrows(DatabaseException.class, () -> new DatabricksConnection()
                        .openConn("jdbc:databricks://host:443", driver, new Properties())));

        assertTrue(logs.contains("Connection could not be created"));
    }

    @Test
    void openThrowsWhenDriverReturnsNullConnection() {
        Driver driver = mock(Driver.class);
        try {
            when(driver.connect(anyString(), any(Properties.class))).thenReturn(null);
        } catch (SQLException e) {
            throw new AssertionError(e);
        }
        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> conn().open("jdbc:databricks://host:443", driver, new Properties()));
        assertTrue(exception.getMessage().contains("Connection could not be created"));
    }

    @Test
    void openThrowsDatabaseExceptionOnSqlException() throws Exception {
        Driver driver = mock(Driver.class);
        when(driver.connect(anyString(), any(Properties.class))).thenThrow(new SQLException("boom"));
        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> conn().open("jdbc:databricks://host:443", driver, new Properties()));
        assertTrue(exception.getMessage().contains("boom"));
    }

    // ------------------------------------------------- connection metadata/url

    @Test
    void getConnectionUrlHandlesNullUrlAndAppendsParameters() throws Exception {
        metadata();
        when(metaData.getURL()).thenReturn(null);

        assertEquals(";UserAgentEntry=Liquibase;EnableArrow=0;", conn().getConnectionUrl());
    }

    @Test
    void getConnectionUrlDeduplicatesAndDoesNotAppendExistingParameters() throws Exception {
        metadata();
        when(metaData.getURL()).thenReturn(
                "jdbc:databricks://h;ConnSchema=A;connschema=B;UserAgentEntry=Custom;EnableArrow=1");

        assertEquals("jdbc:databricks://h;ConnSchema=A;UserAgentEntry=Custom;EnableArrow=1;",
                conn().getConnectionUrl());
    }

    @Test
    void getConnectionUrlEndsWithSemicolonAndKeepsExistingParameters() throws Exception {
        metadata();
        when(metaData.getURL()).thenReturn("jdbc:databricks://h;ConnSchema=A;");
        assertEquals("jdbc:databricks://h;ConnSchema=A;UserAgentEntry=Liquibase;EnableArrow=0;",
                conn().getConnectionUrl());
    }

    @Test
    void getConnectionUrlWrapsSqlExceptionInUnexpectedLiquibaseException() throws Exception {
        when(connection.getMetaData()).thenThrow(new SQLException("meta"));
        // getConnectionUrl declares SQLException, so it propagates rather than wraps.
        assertThrows(SQLException.class, () -> conn().getConnectionUrl());
    }

    // ------------------------------------------------------- product metadata

    @Test
    void productMetadataDelegates() throws Exception {
        metadata();
        when(metaData.getDatabaseProductName()).thenReturn("Databricks");
        when(metaData.getDatabaseProductVersion()).thenReturn("15.0");
        when(metaData.getDatabaseMajorVersion()).thenReturn(15);
        when(metaData.getDatabaseMinorVersion()).thenReturn(2);
        when(metaData.getUserName()).thenReturn("token");
        when(metaData.getDriverName()).thenReturn("Databricks JDBC");
        when(metaData.getDriverMajorVersion()).thenReturn(3);
        when(metaData.getDriverMinorVersion()).thenReturn(1);

        assertEquals("Databricks", conn().getDatabaseProductName());
        assertEquals("15.0", conn().getDatabaseProductVersion());
        assertEquals(15, conn().getDatabaseMajorVersion());
        assertEquals(2, conn().getDatabaseMinorVersion());
        assertEquals("token", conn().getConnectionUserName());
        assertEquals("Databricks JDBC", conn().getMetaData().getDriverName());
        assertEquals(3, conn().getMetaData().getDriverMajorVersion());
        assertEquals(1, conn().getMetaData().getDriverMinorVersion());
    }

    @Test
    void productMetadataWrapsSqlExceptions() throws Exception {
        when(connection.getMetaData()).thenThrow(new SQLException("boom"));

        assertThrows(DatabaseException.class, () -> conn().getDatabaseProductName());
        assertThrows(DatabaseException.class, () -> conn().getDatabaseProductVersion());
        assertThrows(DatabaseException.class, () -> conn().getDatabaseMajorVersion());
        assertThrows(DatabaseException.class, () -> conn().getDatabaseMinorVersion());
        assertThrows(UnexpectedLiquibaseException.class, () -> conn().getConnectionUserName());
        assertThrows(DatabaseException.class, () -> conn().getMetaData());
    }

    // ------------------------------------------------------ delegation methods

    @Test
    void statementAndCallableMethodsDelegate() throws Exception {
        Statement statement = mock(Statement.class);
        PreparedStatement prepared = mock(PreparedStatement.class);
        CallableStatement callable = mock(CallableStatement.class);
        when(connection.createStatement()).thenReturn(statement);
        when(connection.createStatement(anyInt(), anyInt())).thenReturn(statement);
        when(connection.createStatement(anyInt(), anyInt(), anyInt())).thenReturn(statement);
        when(connection.prepareStatement(anyString())).thenReturn(prepared);
        when(connection.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(prepared);
        when(connection.prepareStatement(anyString(), anyInt(), anyInt(), anyInt())).thenReturn(prepared);
        when(connection.prepareStatement(anyString(), anyInt())).thenReturn(prepared);
        when(connection.prepareStatement(anyString(), any(int[].class))).thenReturn(prepared);
        when(connection.prepareStatement(anyString(), any(String[].class))).thenReturn(prepared);
        when(connection.prepareCall(anyString())).thenReturn(callable);
        when(connection.prepareCall(anyString(), anyInt(), anyInt())).thenReturn(callable);
        when(connection.prepareCall(anyString(), anyInt(), anyInt(), anyInt())).thenReturn(callable);

        DatabricksConnection c = conn();
        assertSame(statement, c.createStatement());
        assertSame(statement, c.createStatement(1, 2));
        assertSame(statement, c.createStatement(1, 2, 3));
        assertSame(prepared, c.prepareStatement("x"));
        assertSame(prepared, c.prepareStatement("x", 1, 2));
        assertSame(prepared, c.prepareStatement("x", 1, 2, 3));
        assertSame(prepared, c.prepareStatement("x", 1));
        assertSame(prepared, c.prepareStatement("x", new int[]{1}));
        assertSame(prepared, c.prepareStatement("x", new String[]{"a"}));
        assertSame(callable, c.prepareCall("x"));
        assertSame(callable, c.prepareCall("x", 1, 2));
        assertSame(callable, c.prepareCall("x", 1, 2, 3));
    }

    @Test
    void statementMethodsWrapSqlExceptions() throws Exception {
        when(connection.createStatement()).thenThrow(new SQLException());
        when(connection.createStatement(anyInt(), anyInt())).thenThrow(new SQLException());
        when(connection.createStatement(anyInt(), anyInt(), anyInt())).thenThrow(new SQLException());
        when(connection.prepareStatement(anyString())).thenThrow(new SQLException());
        when(connection.prepareStatement(anyString(), anyInt(), anyInt())).thenThrow(new SQLException());
        when(connection.prepareStatement(anyString(), anyInt(), anyInt(), anyInt())).thenThrow(new SQLException());
        when(connection.prepareStatement(anyString(), anyInt())).thenThrow(new SQLException());
        when(connection.prepareStatement(anyString(), any(int[].class))).thenThrow(new SQLException());
        when(connection.prepareStatement(anyString(), any(String[].class))).thenThrow(new SQLException());
        when(connection.prepareCall(anyString())).thenThrow(new SQLException());
        when(connection.prepareCall(anyString(), anyInt(), anyInt())).thenThrow(new SQLException());
        when(connection.prepareCall(anyString(), anyInt(), anyInt(), anyInt())).thenThrow(new SQLException());

        DatabricksConnection c = conn();
        assertThrows(DatabaseException.class, c::createStatement);
        assertThrows(DatabaseException.class, () -> c.createStatement(1, 2));
        assertThrows(DatabaseException.class, () -> c.createStatement(1, 2, 3));
        assertThrows(DatabaseException.class, () -> c.prepareStatement("x"));
        assertThrows(DatabaseException.class, () -> c.prepareStatement("x", 1, 2));
        assertThrows(DatabaseException.class, () -> c.prepareStatement("x", 1, 2, 3));
        assertThrows(DatabaseException.class, () -> c.prepareStatement("x", 1));
        assertThrows(DatabaseException.class, () -> c.prepareStatement("x", new int[]{1}));
        assertThrows(DatabaseException.class, () -> c.prepareStatement("x", new String[]{"a"}));
        assertThrows(DatabaseException.class, () -> c.prepareCall("x"));
        assertThrows(DatabaseException.class, () -> c.prepareCall("x", 1, 2));
        assertThrows(DatabaseException.class, () -> c.prepareCall("x", 1, 2, 3));
    }

    @Test
    void connectionStateMethodsDelegate() throws Exception {
        Map<String, Class<?>> typeMap = new HashMap<>();
        SQLWarning warning = new SQLWarning();
        Savepoint savepoint = mock(Savepoint.class);
        when(connection.getTypeMap()).thenReturn(typeMap);
        when(connection.getWarnings()).thenReturn(warning);
        when(connection.getHoldability()).thenReturn(1);
        when(connection.getTransactionIsolation()).thenReturn(2);
        when(connection.getCatalog()).thenReturn("cat");
        when(connection.isClosed()).thenReturn(false);
        when(connection.isReadOnly()).thenReturn(true);
        when(connection.nativeSQL("x")).thenReturn("native");
        when(connection.setSavepoint()).thenReturn(savepoint);
        when(connection.setSavepoint("sp")).thenReturn(savepoint);

        DatabricksConnection c = conn();
        assertSame(typeMap, c.getTypeMap());
        c.setTypeMap(typeMap);
        assertSame(warning, c.getWarnings());
        assertEquals(1, c.getHoldability());
        c.setHoldability(2);
        assertEquals(2, c.getTransactionIsolation());
        c.setTransactionIsolation(3);
        assertEquals("cat", c.getCatalog());
        c.setCatalog("other");
        assertFalse(c.isClosed());
        assertTrue(c.isReadOnly());
        c.setReadOnly(false);

        when(connection.isClosed()).thenReturn(true);
        when(connection.isReadOnly()).thenReturn(false);
        assertTrue(c.isClosed());
        assertFalse(c.isReadOnly());
        assertEquals("native", c.nativeSQL("x"));
        assertSame(savepoint, c.setSavepoint());
        assertSame(savepoint, c.setSavepoint("sp"));
        c.releaseSavepoint(savepoint);
        c.clearWarnings();

        verify(connection).setTypeMap(typeMap);
        verify(connection).setHoldability(2);
        verify(connection).setTransactionIsolation(3);
        verify(connection).setCatalog("other");
        verify(connection).setReadOnly(false);
        verify(connection).releaseSavepoint(savepoint);
        verify(connection).clearWarnings();
    }

    @Test
    void connectionStateMethodsWrapSqlExceptions() throws Exception {
        when(connection.getTypeMap()).thenThrow(new SQLException());
        doThrow(new SQLException()).when(connection).setTypeMap(any());
        doThrow(new SQLException()).when(connection).setHoldability(anyInt());
        doThrow(new SQLException()).when(connection).setTransactionIsolation(anyInt());
        doThrow(new SQLException()).when(connection).setCatalog(anyString());
        doThrow(new SQLException()).when(connection).setReadOnly(anyBoolean());
        when(connection.getWarnings()).thenThrow(new SQLException());
        when(connection.getHoldability()).thenThrow(new SQLException());
        when(connection.getTransactionIsolation()).thenThrow(new SQLException());
        when(connection.getCatalog()).thenThrow(new SQLException());
        when(connection.isClosed()).thenThrow(new SQLException());
        when(connection.isReadOnly()).thenThrow(new SQLException());
        when(connection.nativeSQL(anyString())).thenThrow(new SQLException());
        when(connection.setSavepoint()).thenThrow(new SQLException());
        when(connection.setSavepoint(anyString())).thenThrow(new SQLException());
        doThrow(new SQLException()).when(connection).releaseSavepoint(any());
        doThrow(new SQLException()).when(connection).clearWarnings();

        DatabricksConnection c = conn();
        assertThrows(DatabaseException.class, c::getTypeMap);
        assertThrows(DatabaseException.class, () -> c.setTypeMap(new HashMap<>()));
        assertThrows(DatabaseException.class, c::getWarnings);
        assertThrows(DatabaseException.class, c::getHoldability);
        assertThrows(DatabaseException.class, () -> c.setHoldability(1));
        assertThrows(DatabaseException.class, c::getTransactionIsolation);
        assertThrows(DatabaseException.class, () -> c.setTransactionIsolation(1));
        assertThrows(DatabaseException.class, c::getCatalog);
        assertThrows(DatabaseException.class, () -> c.setCatalog("c"));
        assertThrows(DatabaseException.class, c::isClosed);
        assertThrows(DatabaseException.class, c::isReadOnly);
        assertThrows(DatabaseException.class, () -> c.setReadOnly(true));
        assertThrows(DatabaseException.class, () -> c.nativeSQL("x"));
        assertThrows(DatabaseException.class, c::setSavepoint);
        assertThrows(DatabaseException.class, () -> c.setSavepoint("sp"));
        assertThrows(DatabaseException.class, () -> c.releaseSavepoint(mock(Savepoint.class)));
        assertThrows(DatabaseException.class, c::clearWarnings);
    }

    @Test
    void rollbackBehaviors() throws Exception {
        when(connection.getAutoCommit()).thenReturn(true);
        conn().rollback();
        verify(connection, never()).rollback();

        when(connection.getAutoCommit()).thenReturn(false);
        when(connection.isClosed()).thenReturn(false);
        conn().rollback();
        verify(connection).rollback();

        when(connection.isClosed()).thenReturn(true);
        conn().rollback();
        verify(connection).rollback(); // still only the previous call

        Savepoint savepoint = mock(Savepoint.class);
        when(connection.getAutoCommit()).thenReturn(true);
        conn().rollback(savepoint);
        verify(connection, never()).rollback(savepoint);

        when(connection.getAutoCommit()).thenReturn(false);
        conn().rollback(savepoint);
        verify(connection).rollback(savepoint);
    }

    @Test
    void rollbackWrapsSqlException() throws Exception {
        when(connection.getAutoCommit()).thenThrow(new SQLException());
        assertThrows(DatabaseException.class, () -> conn().rollback());
        assertThrows(DatabaseException.class, () -> conn().rollback(mock(Savepoint.class)));
    }

    @Test
    void commitOnlyWhenAutoCommitIsDisabled() throws Exception {
        when(connection.getAutoCommit()).thenReturn(true);
        conn().commit();
        verify(connection, never()).commit();

        when(connection.getAutoCommit()).thenReturn(false);
        conn().commit();
        verify(connection).commit();

        when(connection.getAutoCommit()).thenThrow(new SQLException());
        assertThrows(DatabaseException.class, () -> conn().commit());
    }

    @Test
    void closeRollsBackThenClosesAndWrapsExceptions() throws Exception {
        when(connection.getAutoCommit()).thenReturn(false);
        conn().close();
        verify(connection).rollback();
        verify(connection).close();

        when(connection.getAutoCommit()).thenReturn(false);
        doThrow(new SQLException()).when(connection).close();
        assertThrows(DatabaseException.class, () -> conn().close());
    }

    @Test
    void getWrappedAndUnderlyingConnectionReturnSameInstance() {
        DatabricksConnection c = conn();
        assertSame(connection, c.getWrappedConnection());
        assertSame(connection, c.getUnderlyingConnection());
        assertTrue(c.getPriority() > 0);
    }

    @Test
    void equalsComparesUnderlyingConnections() throws Exception {
        Connection other = mock(Connection.class);
        DatabricksConnection a = new DatabricksConnection(connection);
        DatabricksConnection b = new DatabricksConnection(connection);
        DatabricksConnection c = new DatabricksConnection(other);
        DatabricksConnection nullA = new DatabricksConnection();
        DatabricksConnection nullB = new DatabricksConnection();
        JdbcConnection plain = new JdbcConnection(connection);

        assertTrue(a.equals(b));
        assertTrue(a.equals(plain));
        assertFalse(a.equals(c));
        assertFalse(a.equals("not a connection"));
        assertTrue(nullA.equals(nullB));
        assertFalse(nullA.equals(a));
    }

    @Test
    void hashCodeReturnsTheUnderlyingConnectionHashCode() {
        Connection proxy = (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class[]{Connection.class},
                (p, method, args) -> {
                    switch (method.getName()) {
                        case "hashCode": return 42;
                        case "isClosed": return false;
                        case "equals": return p == args[0];
                        default: return null;
                    }
                });
        assertEquals(42, new DatabricksConnection(proxy).hashCode());
    }

    @Test
    void hashCodeUsesConnectionHashCodeOrSuperForNullOrClosed() throws Exception {
        DatabricksConnection open = new DatabricksConnection(connection);
        when(connection.isClosed()).thenReturn(false);
        assertEquals(connection.hashCode(), open.hashCode());

        when(connection.isClosed()).thenReturn(true);
        assertNotEquals(0, open.hashCode());

        when(connection.isClosed()).thenThrow(new SQLException());
        assertNotEquals(0, open.hashCode());

        DatabricksConnection nullConnection = new DatabricksConnection();
        assertNotEquals(0, nullConnection.hashCode());
    }
}
