package liquibase.ext.databricks.database;

import java.sql.Statement;

import liquibase.database.DatabaseConnection;
import liquibase.exception.DatabaseException;
import org.junit.jupiter.api.Test;

import java.sql.DatabaseMetaData;
import java.sql.ResultSet;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Regression tests for unguarded JDBC values that used to raise a NullPointerException.
 */
class DatabricksDatabaseNullSafetyRegressionTest {

    @Test
    void nullProductNameIsNotADatabricksConnection() throws Exception {
        DatabaseConnection connection = mock(DatabaseConnection.class);
        when(connection.getDatabaseProductName()).thenReturn(null);

        assertFalse(new DatabricksDatabase().isCorrectDatabaseImplementation(connection));
    }

    @Test
    void nullSchemaNameFromMetadataDoesNotThrowNullPointerException() throws Exception {
        DatabricksConnection connection = mock(DatabricksConnection.class);
        when(connection.getCatalog()).thenReturn("catalog");
        Statement statement = mock(Statement.class);
        ResultSet currentSchema = mock(ResultSet.class);
        when(connection.createStatement()).thenReturn(statement);
        when(statement.executeQuery("SELECT CURRENT_SCHEMA()")).thenReturn(currentSchema);
        when(currentSchema.next()).thenReturn(true);
        when(currentSchema.getString(1)).thenReturn("schema");

        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        when(connection.getMetaData()).thenReturn(metaData);
        ResultSet schemas = mock(ResultSet.class);
        when(metaData.getSchemas("catalog", "schema")).thenReturn(schemas);
        when(schemas.next()).thenReturn(true, false);
        when(schemas.getString(1)).thenReturn(null);

        DatabricksDatabase database = new DatabricksDatabase() {
            @Override
            public DatabaseConnection getConnection() {
                return connection;
            }
        };

        assertThrows(DatabaseException.class, database::checkDatabaseConnection);
    }
}
