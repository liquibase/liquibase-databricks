package liquibase.ext.databricks.change.addCheckConstraint;

import liquibase.change.Change;
import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.change.dropCheckConstraint.DropCheckConstraintChangeDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AddCheckConstraintChangeDatabricksTest {

    private AddCheckConstraintChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new AddCheckConstraintChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        change.setTableName("orders");
        change.setConstraintName("ck_positive");
        change.setConstraintBody("id > 0");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void validateFailsWhenAllRequiredFieldsAreMissing() {
        ValidationErrors errors = new AddCheckConstraintChangeDatabricks().validate(database);

        assertTrue(errors.hasErrors());
        assertEquals(3, errors.getErrorMessages().size());
        assertTrue(errors.getErrorMessages().contains(
                "tableName is required for addCheckConstraint on databricks"));
        assertTrue(errors.getErrorMessages().contains(
                "constraintName is required for addCheckConstraint on databricks"));
        assertTrue(errors.getErrorMessages().contains(
                "constraintBody is required for addCheckConstraint on databricks"));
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
        AddCheckConstraintStatementDatabricks statement =
                assertInstanceOf(AddCheckConstraintStatementDatabricks.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
        assertEquals("ck_positive", statement.getConstraintName());
        assertEquals("id > 0", statement.getConstraintBody());
    }

    @Test
    void createInversesReturnsDropCheckConstraintWithCopiedFields() {
        Change[] inverses = change.createInverses();

        assertEquals(1, inverses.length);
        DropCheckConstraintChangeDatabricks inverse =
                assertInstanceOf(DropCheckConstraintChangeDatabricks.class, inverses[0]);
        assertEquals("orders", inverse.getTableName());
        assertEquals("gold", inverse.getSchemaName());
        assertEquals("main", inverse.getCatalogName());
        assertEquals("ck_positive", inverse.getConstraintName());
    }

    @Test
    void confirmationMessageContainsQualifiedTableAndConstraintName() {
        assertEquals("main.gold.orders successfully Added check constraint ck_positive.",
                change.getConfirmationMessage());
    }

    @Test
    void gettersAndSettersRoundTrip() {
        assertEquals("main", change.getCatalogName());
        assertEquals("gold", change.getSchemaName());
        assertEquals("orders", change.getTableName());
        assertEquals("ck_positive", change.getConstraintName());
        assertEquals("id > 0", change.getConstraintBody());

        change.setConstraintName("ck_other");
        change.setConstraintBody("id >= 0");
        assertEquals("ck_other", change.getConstraintName());
        assertEquals("id >= 0", change.getConstraintBody());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        AddCheckConstraintStatementDatabricks statement = new AddCheckConstraintStatementDatabricks();
        statement.setCatalogName("cat");
        statement.setSchemaName("sch");
        statement.setTableName("tbl");
        statement.setConstraintName("ck");
        statement.setConstraintBody("id > 0");

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertEquals("ck", statement.getConstraintName());
        assertEquals("id > 0", statement.getConstraintBody());
    }
}
