package liquibase.ext.databricks.change.dropCheckConstraint;

import liquibase.change.Change;
import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DropCheckConstraintChangeDatabricksTest {

    private DropCheckConstraintChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new DropCheckConstraintChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        change.setTableName("orders");
        change.setConstraintName("ck_positive");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void validateFailsWhenRequiredFieldsAreMissing() {
        ValidationErrors errors = new DropCheckConstraintChangeDatabricks().validate(database);

        assertTrue(errors.hasErrors());
        assertEquals(2, errors.getErrorMessages().size());
        assertTrue(errors.getErrorMessages().contains(
                "tableName is required for dropCheckConstraint on databricks"));
        assertTrue(errors.getErrorMessages().contains(
                "constraintName is required for dropCheckConstraint on databricks"));
    }

    @Test
    void validatePassesWhenAllRequiredFieldsArePresent() {
        ValidationErrors errors = change.validate(database);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void generateStatementsCopiesAllFields() {
        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        DropCheckConstraintStatementDatabricks statement =
                assertInstanceOf(DropCheckConstraintStatementDatabricks.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
        assertEquals("ck_positive", statement.getConstraintName());
    }

    @Test
    void createInversesReturnsEmptyArray() {
        Change[] inverses = change.createInverses();
        assertEquals(0, inverses.length);
    }

    @Test
    void confirmationMessageContainsQualifiedTableAndConstraintName() {
        assertEquals("main.gold.orders successfully Dropped check constraint ck_positive.",
                change.getConfirmationMessage());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        DropCheckConstraintStatementDatabricks statement = new DropCheckConstraintStatementDatabricks();
        statement.setCatalogName("cat");
        statement.setSchemaName("sch");
        statement.setTableName("tbl");
        statement.setConstraintName("ck");

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertEquals("ck", statement.getConstraintName());
    }
}
