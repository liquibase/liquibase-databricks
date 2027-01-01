package liquibase.ext.databricks.sqlgenerator;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import liquibase.statement.core.InsertOrUpdateStatement;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests for the empty column map and for the substring-based key-column check in the
 * MERGE generator.
 */
class InsertOrUpdateGeneratorRegressionTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    @Test
    void emptyColumnMapDoesNotThrow() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "my_table", "id");

        Sql[] sql = assertDoesNotThrow(() ->
                new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null));
        assertTrue(sql[0].toSql().contains("INSERT () VALUES ()"));
    }

    @Test
    void columnsWhoseNameIsASubstringOfTheKeyAreStillUpdated() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "my_table", "id");
        statement.addColumnValue("id", 1);
        statement.addColumnValue("d", "value");

        String sql = new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null)[0].toSql();

        assertTrue(sql.contains("target.d = 'value'"), sql);
    }
}
