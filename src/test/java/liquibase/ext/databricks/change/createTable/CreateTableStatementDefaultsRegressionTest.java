package liquibase.ext.databricks.change.createTable;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.ext.databricks.sqlgenerator.CreateTableGeneratorDatabricks;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression test for the nullable cluster/partition lists in a fresh
 * {@link CreateTableStatementDatabricks}.
 */
class CreateTableStatementDefaultsRegressionTest {

    @Test
    void freshStatementHasEmptyClusterAndPartitionLists() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "schema", "my_table");

        assertTrue(statement.getClusterColumns().isEmpty());
        assertTrue(statement.getPartitionColumns().isEmpty());
        assertFalse(new CreateTableGeneratorDatabricks()
                .validate(statement, new DatabricksDatabase(), null).hasErrors());
    }
}
