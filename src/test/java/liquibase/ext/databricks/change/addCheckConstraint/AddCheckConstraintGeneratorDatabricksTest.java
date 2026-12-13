package liquibase.ext.databricks.change.addCheckConstraint;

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

class AddCheckConstraintGeneratorDatabricksTest {

    private AddCheckConstraintGeneratorDatabricks generator;
    private DatabricksDatabase database;
    private AddCheckConstraintStatementDatabricks statement;

    @BeforeEach
    void setUp() {
        generator = new AddCheckConstraintGeneratorDatabricks();
        database = new DatabricksDatabase();
        statement = new AddCheckConstraintStatementDatabricks();
        statement.setCatalogName("main");
        statement.setSchemaName("gold");
        statement.setTableName("orders");
        statement.setConstraintName("ck_positive");
        statement.setConstraintBody("id > 0");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, new H2Database()));
    }

    @Test
    void validateRequiresAllThreeFields() {
        ValidationErrors errors = generator.validate(new AddCheckConstraintStatementDatabricks(), database, null);

        assertEquals(List.of(
                "tableName is required",
                "constraintName is required",
                "constraintBody is required"), errors.getErrorMessages());
    }

    @Test
    void validateReportsMissingConstraintFieldsIndividually() {
        AddCheckConstraintStatementDatabricks partial = new AddCheckConstraintStatementDatabricks();
        partial.setTableName("orders");

        ValidationErrors errors = generator.validate(partial, database, null);

        assertEquals(List.of("constraintName is required", "constraintBody is required"),
                errors.getErrorMessages());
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
        assertEquals(
                "ALTER TABLE main.gold.orders ADD CONSTRAINT ck_positive CHECK (id > 0)",
                sql[0].toSql());
    }

    @Test
    void generateSqlEscapesReservedTableNameButNotConstraintName() {
        statement.setCatalogName(null);
        statement.setSchemaName(null);
        statement.setTableName("select");

        Sql[] sql = generator.generateSql(statement, database, null);

        assertEquals(
                "ALTER TABLE `select` ADD CONSTRAINT ck_positive CHECK (id > 0)",
                sql[0].toSql());
    }
}
