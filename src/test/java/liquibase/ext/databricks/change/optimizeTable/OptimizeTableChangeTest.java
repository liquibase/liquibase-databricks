package liquibase.ext.databricks.change.optimizeTable;

import liquibase.change.Change;
import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptimizeTableChangeTest {

    private OptimizeTableChange change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new OptimizeTableChange();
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
        ValidationErrors errors = new OptimizeTableChange().validate(database);

        assertTrue(errors.hasErrors());
        assertEquals(List.of("tableName is required for optimizeTable on databricks"),
                errors.getErrorMessages());
    }

    @Test
    void validatePassesWithTableName() {
        ValidationErrors errors = change.validate(database);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void confirmationMessageContainsQualifiedTableName() {
        assertEquals("main.gold.orders successfully optimized.", change.getConfirmationMessage());
    }

    @Test
    void createInversesReturnsEmptyArray() {
        Change[] inverses = change.createInverses();
        assertEquals(0, inverses.length);
    }

    @Test
    void generateStatementsWithNullZorderColumnsUsesEmptyList() {
        change.setZorderColumns(null);

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        OptimizeTableStatement statement = assertInstanceOf(OptimizeTableStatement.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
        assertEquals(new ArrayList<>(), statement.getZorderColumns());
    }

    @Test
    void generateStatementsSplitsCommaSeparatedZorderColumns() {
        change.setZorderColumns("a, b,c");

        OptimizeTableStatement statement =
                (OptimizeTableStatement) change.generateStatements(database)[0];

        assertEquals(List.of("a", "b", "c"), statement.getZorderColumns());
    }

    @Test
    void generateStatementsWithSingleZorderColumn() {
        change.setZorderColumns("a");

        OptimizeTableStatement statement =
                (OptimizeTableStatement) change.generateStatements(database)[0];

        assertEquals(List.of("a"), statement.getZorderColumns());
    }

    @Test
    void zorderColumnsGetterAndSetterRoundTrip() {
        change.setZorderColumns("col");
        assertEquals("col", change.getZorderColumns());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        OptimizeTableStatement statement = new OptimizeTableStatement();
        ArrayList<String> zorder = new ArrayList<>(List.of("a"));

        statement.setCatalogName("cat");
        statement.setSchemaName("sch");
        statement.setTableName("tbl");
        statement.setZorderColumns(zorder);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertSame(zorder, statement.getZorderColumns());
    }
}
