package liquibase.ext.databricks.change.vacuumTable;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class VacuumTableGeneratorTest {

    private VacuumTableGenerator generator;
    private DatabricksDatabase database;
    private VacuumTableStatement statement;

    @BeforeEach
    void setUp() {
        generator = new VacuumTableGenerator();
        database = new DatabricksDatabase();
        statement = new VacuumTableStatement();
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
        ValidationErrors errors = generator.validate(new VacuumTableStatement(), database, null);

        assertEquals(List.of("tableName is required"), errors.getErrorMessages());
    }

    @Test
    void validatePassesWithTableName() {
        ValidationErrors errors = generator.validate(statement, database, null);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void generateSqlWithoutRetentionHasExactSql() {
        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(1, sql.length);
        assertEquals("VACUUM main.gold.orders", sql[0].toSql());
    }

    @Test
    void generateSqlWithRetentionHasExactSql() {
        statement.setRetentionHours(24);

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("VACUUM main.gold.orders RETAIN 24 HOURS", sql[0].toSql());
    }

    @Test
    void generateSqlWithZeroRetentionHasExactSql() {
        statement.setRetentionHours(0);

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("VACUUM main.gold.orders RETAIN 0 HOURS", sql[0].toSql());
    }

    @Test
    void generateSqlWithNegativeRetentionHasExactSql() {
        statement.setRetentionHours(-5);

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("VACUUM main.gold.orders RETAIN -5 HOURS", sql[0].toSql());
    }

    @Test
    void generateSqlEscapesReservedTableName() {
        statement.setCatalogName(null);
        statement.setSchemaName(null);
        statement.setTableName("select");

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("VACUUM `select`", sql[0].toSql());
    }
}
