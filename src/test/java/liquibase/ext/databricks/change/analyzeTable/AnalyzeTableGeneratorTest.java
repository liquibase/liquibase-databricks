package liquibase.ext.databricks.change.analyzeTable;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AnalyzeTableGeneratorTest {

    private AnalyzeTableGenerator generator;
    private DatabricksDatabase database;
    private AnalyzeTableStatement statement;

    @BeforeEach
    void setUp() {
        generator = new AnalyzeTableGenerator();
        database = new DatabricksDatabase();
        statement = new AnalyzeTableStatement();
        statement.setCatalogName("main");
        statement.setSchemaName("gold");
        statement.setTableName("orders");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, new H2Database()));
    }

    @Test
    void validateRequiresTableName() {
        ValidationErrors errors = generator.validate(new AnalyzeTableStatement(), database, null);

        assertTrue(errors.hasErrors());
        assertEquals(List.of("tableName is required"), errors.getErrorMessages());
    }

    @Test
    void validatePassesWithTableName() {
        ValidationErrors errors = generator.validate(statement, database, null);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void generateSqlWithPartitionAndColumnsHasExactSql() {
        Map<String, String> partition = new LinkedHashMap<>();
        partition.put("dt", "2024-01-01");
        statement.setPartition(partition);
        statement.setAnalyzeColumns(new ArrayList<>(List.of("a", "b")));

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(1, sql.length);
        assertEquals(
                "ANALYZE TABLE main.gold.orders PARTITION (dt = '2024-01-01') COMPUTE STATISTICS FOR COLUMNS  (a, b)",
                sql[0].toSql());
    }

    @Test
    void generateSqlWithPartitionWithoutColumnsHasExactSql() {
        Map<String, String> partition = new LinkedHashMap<>();
        partition.put("dt", "2024-01-01");
        statement.setPartition(partition);
        statement.setAnalyzeColumns(new ArrayList<>());

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(
                "ANALYZE TABLE main.gold.orders PARTITION (dt = '2024-01-01') COMPUTE STATISTICS",
                sql[0].toSql());
    }

    @Test
    void generateSqlWithoutPartitionWithoutColumnsHasExactSql() {
        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("ANALYZE TABLE main.gold.orders COMPUTE STATISTICS", sql[0].toSql());
    }

    @Test
    void generateSqlWithoutPartitionWithColumnsHasExactSql() {
        statement.setAnalyzeColumns(new ArrayList<>(List.of("a", "b")));

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(
                "ANALYZE TABLE main.gold.orders COMPUTE STATISTICS FOR COLUMNS  (a, b)",
                sql[0].toSql());
    }

    @Test
    void generateSqlEscapesReservedTableName() {
        statement.setCatalogName(null);
        statement.setSchemaName(null);
        statement.setTableName("select");

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("ANALYZE TABLE `select` COMPUTE STATISTICS", sql[0].toSql());
    }

    @Test
    void generateSqlThrowsNullPointerExceptionWhenPartitionIsNull() {
        statement.setPartition(null);
        assertThrows(NullPointerException.class, () -> generator.generateSql(statement, database, null));
    }

    @Test
    void generateSqlThrowsNullPointerExceptionWhenAnalyzeColumnsIsNull() {
        statement.setAnalyzeColumns(null);
        assertThrows(NullPointerException.class, () -> generator.generateSql(statement, database, null));
    }
}
