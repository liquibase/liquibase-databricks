package liquibase.ext.databricks.change.vacuumTable;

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

class VacuumTableChangeTest {

    private VacuumTableChange change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new VacuumTableChange();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        change.setTableName("orders");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void validateFailsWithoutTableName() {
        ValidationErrors errors = new VacuumTableChange().validate(database);

        assertEquals(List.of("tableName is required for vacuumTable on databricks"),
                errors.getErrorMessages());
    }

    @Test
    void validatePassesWithTableName() {
        ValidationErrors errors = change.validate(database);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void confirmationMessageContainsQualifiedTableName() {
        assertEquals("main.gold.orders successfully vacuumed.", change.getConfirmationMessage());
    }

    @Test
    void createInversesReturnsEmptyArray() {
        Change[] inverses = change.createInverses();
        assertEquals(0, inverses.length);
    }

    @Test
    void nullRetentionHoursDefaultsTo168() {
        change.setRetentionHours(null);

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        VacuumTableStatement statement = assertInstanceOf(VacuumTableStatement.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
        assertEquals(168, statement.getRetentionHours());
    }

    @Test
    void explicitRetentionHoursAreCopied() {
        change.setRetentionHours(24);

        VacuumTableStatement statement = (VacuumTableStatement) change.generateStatements(database)[0];

        assertEquals(24, statement.getRetentionHours());
    }

    @Test
    void zeroRetentionHoursIsKept() {
        change.setRetentionHours(0);

        VacuumTableStatement statement = (VacuumTableStatement) change.generateStatements(database)[0];

        assertEquals(0, statement.getRetentionHours());
    }

    @Test
    void negativeRetentionHoursIsKept() {
        change.setRetentionHours(-5);

        VacuumTableStatement statement = (VacuumTableStatement) change.generateStatements(database)[0];

        assertEquals(-5, statement.getRetentionHours());
    }

    @Test
    void retentionHoursGetterAndSetterRoundTrip() {
        change.setRetentionHours(72);
        assertEquals(72, change.getRetentionHours());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        VacuumTableStatement statement = new VacuumTableStatement();

        statement.setCatalogName("cat");
        statement.setSchemaName("sch");
        statement.setTableName("tbl");
        statement.setRetentionHours(12);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertEquals(12, statement.getRetentionHours());
    }
}
