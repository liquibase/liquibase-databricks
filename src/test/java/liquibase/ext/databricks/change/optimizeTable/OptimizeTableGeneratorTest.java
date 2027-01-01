package liquibase.ext.databricks.change.optimizeTable;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptimizeTableGeneratorTest {

    private OptimizeTableGenerator generator;
    private DatabricksDatabase database;
    private OptimizeTableStatement statement;

    @BeforeEach
    void setUp() {
        generator = new OptimizeTableGenerator();
        database = new DatabricksDatabase();
        statement = new OptimizeTableStatement();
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
        ValidationErrors errors = generator.validate(new OptimizeTableStatement(), database, null);

        assertEquals(List.of("tableName is required"), errors.getErrorMessages());
    }

    @Test
    void validatePassesWithTableName() {
        ValidationErrors errors = generator.validate(statement, database, null);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void generateSqlWithoutZorderHasExactSql() {
        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(1, sql.length);
        assertEquals("OPTIMIZE main.gold.orders", sql[0].toSql());
    }

    @Test
    void generateSqlWithZorderHasExactSql() {
        statement.setZorderColumns(new ArrayList<>(List.of("a", "b", "c")));

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("OPTIMIZE main.gold.orders ZORDER BY (a, b, c)", sql[0].toSql());
    }

    @Test
    void generateSqlWithEmptyZorderListOmitsClause() {
        statement.setZorderColumns(new ArrayList<>());

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("OPTIMIZE main.gold.orders", sql[0].toSql());
    }

    @Test
    void generateSqlEscapesReservedTableName() {
        statement.setCatalogName(null);
        statement.setSchemaName(null);
        statement.setTableName("select");

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("OPTIMIZE `select`", sql[0].toSql());
    }
}
