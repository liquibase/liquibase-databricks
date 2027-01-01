package liquibase.ext.databricks.change.analyzeTable;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Regression test for the missing separator between the table name and
 * {@code COMPUTE STATISTICS FOR COLUMNS}.
 */
class AnalyzeTableGeneratorRegressionTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    @Test
    void columnsWithoutPartitionAreSeparatedFromTheTableNameByASpace() {
        AnalyzeTableStatement statement = new AnalyzeTableStatement();
        statement.setCatalogName("main");
        statement.setSchemaName("schema");
        statement.setTableName("my_table");
        statement.setAnalyzeColumns(Collections.singletonList("a"));

        Sql[] sql = new AnalyzeTableGenerator().generateSql(statement, database, null);

        assertEquals("ANALYZE TABLE main.schema.my_table COMPUTE STATISTICS FOR COLUMNS  (a)", sql[0].toSql());
    }
}
