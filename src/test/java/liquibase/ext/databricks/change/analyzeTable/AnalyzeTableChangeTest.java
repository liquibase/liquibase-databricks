package liquibase.ext.databricks.change.analyzeTable;

import liquibase.change.Change;
import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AnalyzeTableChangeTest {

    private AnalyzeTableChange change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new AnalyzeTableChange();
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
        AnalyzeTableChange empty = new AnalyzeTableChange();
        ValidationErrors errors = empty.validate(database);

        assertTrue(errors.hasErrors());
        assertEquals(List.of("tableName is required for analyzeTable on databricks"),
                errors.getErrorMessages());
    }

    @Test
    void validatePassesWithTableName() {
        ValidationErrors errors = change.validate(database);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void confirmationMessageContainsQualifiedTableName() {
        assertEquals("main.gold.orders successfully analyzed.", change.getConfirmationMessage());
    }

    @Test
    void createInversesReturnsEmptyArray() {
        Change[] inverses = change.createInverses();
        assertEquals(0, inverses.length);
    }

    @Test
    void generateStatementsWithNullPartitionUsesEmptyMap() {
        change.setPartition(null);

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        AnalyzeTableStatement statement = assertInstanceOf(AnalyzeTableStatement.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
        assertTrue(statement.getPartition().isEmpty());
        assertTrue(statement.getAnalyzeColumns().isEmpty());
    }

    @Test
    void generateStatementsCopiesPartitionMap() {
        Map<String, String> partition = new LinkedHashMap<>();
        partition.put("dt", "2024-01-01");
        change.setPartition(partition);

        AnalyzeTableStatement statement = (AnalyzeTableStatement) change.generateStatements(database)[0];

        assertSame(partition, statement.getPartition());
        assertEquals("2024-01-01", statement.getPartition().get("dt"));
    }

    @Test
    void generateStatementsWithNullAnalyzeColumnsUsesEmptyList() {
        change.setAnalyzeColumns(null);

        AnalyzeTableStatement statement = (AnalyzeTableStatement) change.generateStatements(database)[0];

        assertEquals(new ArrayList<>(), statement.getAnalyzeColumns());
    }

    @Test
    void generateStatementsCopiesAnalyzeColumns() {
        List<String> columns = new ArrayList<>(List.of("a", "b"));
        change.setAnalyzeColumns(columns);

        AnalyzeTableStatement statement = (AnalyzeTableStatement) change.generateStatements(database)[0];

        assertSame(columns, statement.getAnalyzeColumns());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        AnalyzeTableStatement statement = new AnalyzeTableStatement();
        Map<String, String> partition = Collections.singletonMap("dt", "2024-01-01");
        List<String> columns = new ArrayList<>(List.of("a"));

        statement.setCatalogName("cat");
        statement.setSchemaName("sch");
        statement.setTableName("tbl");
        statement.setPartition(partition);
        statement.setAnalyzeColumns(columns);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertSame(partition, statement.getPartition());
        assertSame(columns, statement.getAnalyzeColumns());
    }
}
