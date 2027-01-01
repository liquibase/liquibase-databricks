package liquibase.ext.databricks.sqlgenerator;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.core.CreateIndexStatement;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Regression test for malformed SQL when an index has no columns.
 */
class CreateIndexGeneratorRegressionTest {

    @Test
    void zeroColumnsGenerateClusterByNone() {
        CreateIndexStatement statement = new CreateIndexStatement("idx", "main", "schema", "my_table", false, null);

        assertEquals("ALTER TABLE main.schema.my_table CLUSTER BY NONE",
                new CreateIndexGeneratorDatabricks().generateSql(
                        statement, new DatabricksDatabase(), null)[0].toSql());
    }
}
