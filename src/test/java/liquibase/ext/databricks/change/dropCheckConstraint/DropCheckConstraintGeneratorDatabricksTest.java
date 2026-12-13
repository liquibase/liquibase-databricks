package liquibase.ext.databricks.change.dropCheckConstraint;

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

class DropCheckConstraintGeneratorDatabricksTest {

    private DropCheckConstraintGeneratorDatabricks generator;
    private DatabricksDatabase database;
    private DropCheckConstraintStatementDatabricks statement;

    @BeforeEach
    void setUp() {
        generator = new DropCheckConstraintGeneratorDatabricks();
        database = new DatabricksDatabase();
        statement = new DropCheckConstraintStatementDatabricks();
        statement.setCatalogName("main");
        statement.setSchemaName("gold");
        statement.setTableName("orders");
        statement.setConstraintName("ck_positive");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, new H2Database()));
    }

    @Test
    void validateRequiresTableNameAndConstraintName() {
        ValidationErrors errors = generator.validate(new DropCheckConstraintStatementDatabricks(), database, null);

        assertEquals(List.of("tableName is required", "constraintName is required"),
                errors.getErrorMessages());
    }

    @Test
    void validateReportsMissingTableNameOnly() {
        DropCheckConstraintStatementDatabricks partial = new DropCheckConstraintStatementDatabricks();
        partial.setConstraintName("ck");

        ValidationErrors errors = generator.validate(partial, database, null);

        assertEquals(List.of("tableName is required"), errors.getErrorMessages());
    }

    @Test
    void validatePassesWithAllFields() {
        ValidationErrors errors = generator.validate(statement, database, null);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void generateSqlHasExactSql() {
        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(1, sql.length);
        assertEquals("ALTER TABLE main.gold.orders DROP CONSTRAINT ck_positive", sql[0].toSql());
    }

    @Test
    void generateSqlEscapesReservedTableName() {
        statement.setCatalogName(null);
        statement.setSchemaName(null);
        statement.setTableName("select");

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals("ALTER TABLE `select` DROP CONSTRAINT ck_positive", sql[0].toSql());
    }
}
