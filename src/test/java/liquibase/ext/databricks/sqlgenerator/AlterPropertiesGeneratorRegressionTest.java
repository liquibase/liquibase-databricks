package liquibase.ext.databricks.sqlgenerator;

import liquibase.ext.databricks.change.alterTableProperties.AlterTablePropertiesStatementDatabricks;
import liquibase.ext.databricks.change.alterViewProperties.AlterViewPropertiesStatementDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Regression test for the unconditional closing parenthesis emitted when neither
 * {@code setExtendedTableProperties} nor {@code unsetExtendedTableProperties} is present.
 */
class AlterPropertiesGeneratorRegressionTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    @Test
    void tableWithoutPropertiesDoesNotProduceAStrayClosingParenthesis() {
        AlterTablePropertiesStatementDatabricks statement =
                new AlterTablePropertiesStatementDatabricks("main", "schema", "my_table");

        assertEquals("ALTER TABLE main.schema.my_table",
                new AlterTablePropertiesGeneratorDatabricks().generateSql(statement, database, null)[0].toSql());
    }

    @Test
    void viewWithoutPropertiesDoesNotProduceAStrayClosingParenthesis() {
        AlterViewPropertiesStatementDatabricks statement =
                new AlterViewPropertiesStatementDatabricks("main", "schema", "my_view");

        assertEquals("ALTER VIEW main.schema.my_view",
                new AlterViewPropertiesGeneratorDatabricks().generateSql(statement, database, null)[0].toSql());
    }
}
