package liquibase.ext.databricks.database;

import java.sql.DatabaseMetaData;

import liquibase.Scope;
import liquibase.database.DatabaseConnection;
import liquibase.exception.DatabaseException;
import liquibase.ext.databricks.RecordingLogService;
import liquibase.structure.core.Schema;
import org.junit.jupiter.api.Test;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Covers the logging side-effects in {@link DatabricksDatabase}. PIT counts removed log calls
 * as surviving mutants unless tests assert that the message was actually written.
 */
class DatabricksDatabaseLoggingTest {

    private static DatabricksDatabase withConnection(DatabaseConnection connection) {
        return new DatabricksDatabase() {
            @Override
            public DatabaseConnection getConnection() {
                return connection;
            }
        };
    }

    @Test
    void schemaFallbackLogsFailureAndIdentifiedSchema() throws Exception {
        DatabricksConnection connection = mock(DatabricksConnection.class);
        when(connection.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(connection.getURL()).thenReturn("jdbc:databricks://host:443;ConnSchema=url_schema;httpPath=x");
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs,
                () -> withConnection(connection).getConnectionSchemaName());

        assertTrue(logs.contains("Error getting default schema via existing context"));
        assertTrue(logs.contains("SCHEMA IDENTIFIED: url_schema"));
    }

    @Test
    void schemaFallbackLogsWarningWhenUrlHasNoSchema() throws Exception {
        DatabricksConnection connection = mock(DatabricksConnection.class);
        when(connection.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(connection.getURL()).thenThrow(new RuntimeException("url unavailable"));
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs,
                () -> withConnection(connection).getConnectionSchemaName());

        assertTrue(logs.contains("Cannot get default / defined schema from URL or current session."),
                logs.getMessages().toString());
    }

    @Test
    void catalogFallbackLogsFailureAndIdentifiedCatalog() throws Exception {
        DatabricksConnection connection = mock(DatabricksConnection.class);
        when(connection.getCatalog()).thenThrow(new DatabaseException("catalog failed"));
        when(connection.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(connection.getURL()).thenReturn("jdbc:databricks://host:443;ConnCatalog=url_catalog;httpPath=x");
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs,
                () -> withConnection(connection).getConnectionCatalogName());

        assertTrue(logs.contains("Cannot get default / defined CATALOG from current session."));
        assertTrue(logs.contains("Error getting default catalog via existing context"));
        assertTrue(logs.contains("CATALOG IDENTIFIED: url_catalog"));
    }

    @Test
    void catalogFallbackLogsWarningWhenUrlHasNoCatalog() throws Exception {
        DatabricksConnection connection = mock(DatabricksConnection.class);
        when(connection.getCatalog()).thenThrow(new DatabaseException("catalog failed"));
        when(connection.createStatement()).thenThrow(new DatabaseException("statement failed"));
        when(connection.getURL()).thenThrow(new RuntimeException("url unavailable"));
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs,
                () -> withConnection(connection).getConnectionCatalogName());

        assertTrue(logs.contains("Cannot get default / defined CATALOG from URL"),
                logs.getMessages().toString());
    }

    @Test
    void checkDatabaseConnectionLogsSqlExceptionAndDoesNotThrow() throws Exception {
        DatabricksConnection connection = mock(DatabricksConnection.class);
        when(connection.getCatalog()).thenReturn("catalog");
        Statement statement = mock(Statement.class);
        ResultSet resultSet = mock(ResultSet.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery("SELECT CURRENT_SCHEMA()")).thenReturn(resultSet);
        when(resultSet.next()).thenReturn(true);
        when(resultSet.getString(1)).thenReturn("schema");
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        when(connection.getMetaData()).thenReturn(metaData);
        when(metaData.getSchemas("catalog", "schema")).thenThrow(new SQLException("metadata down"));
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs,
                () -> withConnection(connection).checkDatabaseConnection());

        assertTrue(logs.contains("Error checking database connection"));
    }
}
