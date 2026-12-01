package liquibase.ext.databricks.change.alterCluster;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.ext.databricks.parser.NamespaceDetailsDatabricks;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertFalse;

class AlterClusterChangeDatabricksTest {

    private static final String CHANGE_ERROR =
            "Alter Cluster change require list of columns or element 'ClusterBy', please add at least one option.";
    private static final String GENERATOR_ERROR =
            "WARNING! Alter Cluster change require list of columns or element 'ClusterBy', please add at least one option.";
    private static final String NONE_ERROR =
            "WARNING! ClusterBy attribute require attribute 'none=\"true\"'";

    private AlterClusterChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new AlterClusterChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        change.setTableName("orders");
    }

    @Test
    void constructorInitializesNonNullEmptyLists() {
        assertEquals(new ArrayList<>(), change.getColumns());
        assertEquals(new ArrayList<>(), change.getClusterBy());
    }

    @Test
    void supportsReturnsTrueForAnyDatabaseBecauseItIsNotOverridden() {
        // AlterClusterChangeDatabricks inherits AbstractChange.supports(), which always returns true.
        assertTrue(change.supports(database));
        assertTrue(change.supports(new H2Database()));
    }

    @Test
    void gettersReturnEmptyListsWhenFieldsAreNull() {
        change.setColumns(null);
        change.setClusterBy(null);

        assertEquals(new ArrayList<>(), change.getColumns());
        assertEquals(new ArrayList<>(), change.getClusterBy());
    }

    @Test
    void validateOnNewInstanceOnlyReportsGeneratorWarningBecauseListsAreNonNull() {
        ValidationErrors errors = change.validate(database);

        assertEquals(1, errors.getErrorMessages().size());
        assertEquals(GENERATOR_ERROR, errors.getErrorMessages().get(0));
    }

    @Test
    void validatePassesWithColumns() {
        change.setColumns(List.of(column("a")));

        ValidationErrors errors = change.validate(database);

        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void validatePassesWithClusterByNoneTrue() {
        NoneConfig none = new NoneConfig();
        none.setNone("true");
        change.setClusterBy(List.of(none));

        ValidationErrors errors = change.validate(database);

        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void validateReportsGeneratorWarningWhenClusterByIsNotNoneTrue() {
        NoneConfig none = new NoneConfig();
        none.setNone("false");
        change.setClusterBy(List.of(none));

        ValidationErrors errors = change.validate(database);

        assertEquals(1, errors.getErrorMessages().size());
        assertEquals(NONE_ERROR, errors.getErrorMessages().get(0));
    }

    @Test
    void validateBothNullFiresTheChangeLevelError() {
        change.setColumns(null);
        change.setClusterBy(null);

        ValidationErrors errors = change.validate(database);

        assertEquals(2, errors.getErrorMessages().size());
        assertEquals(GENERATOR_ERROR, errors.getErrorMessages().get(0));
        assertEquals(CHANGE_ERROR, errors.getErrorMessages().get(1));
    }

    @Test
    void validateClusterByNullAndEmptyColumnsDoesNotFireChangeLevelError() {
        change.setColumns(null);
        change.setClusterBy(new ArrayList<>());

        ValidationErrors errors = change.validate(database);

        // Only the generator warning is present; the constructor-style empty list hides the
        // "columns == null && clusterBy == null" condition.
        assertEquals(1, errors.getErrorMessages().size());
        assertEquals(GENERATOR_ERROR, errors.getErrorMessages().get(0));
    }

    @Test
    void validateNullNoneValueCausesNullPointerExceptionInGenerator() {
        NoneConfig none = new NoneConfig();
        change.setClusterBy(List.of(none));

        assertThrows(NullPointerException.class, () -> change.validate(database));
    }

    @Test
    void generateStatementsCopiesColumnsOnly() {
        ColumnConfig column = column("a");
        change.setColumns(List.of(column));

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        AlterClusterDatabricksStatement statement =
                assertInstanceOf(AlterClusterDatabricksStatement.class, statements[0]);
        assertEquals("orders", statement.getTableName());
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertSame(change.getColumns(), statement.getColumns());
        assertNull(statement.getClusterBy());
    }

    @Test
    void generateStatementsCopiesClusterByOnly() {
        NoneConfig none = new NoneConfig();
        none.setNone("true");
        change.setClusterBy(List.of(none));

        AlterClusterDatabricksStatement statement =
                (AlterClusterDatabricksStatement) change.generateStatements(database)[0];

        assertSame(change.getClusterBy(), statement.getClusterBy());
        assertNull(statement.getColumns());
    }

    @Test
    void generateStatementsPrefersColumnsWhenBothAreNonEmpty() {
        change.setColumns(List.of(column("a")));
        NoneConfig none = new NoneConfig();
        none.setNone("true");
        change.setClusterBy(List.of(none));

        AlterClusterDatabricksStatement statement =
                (AlterClusterDatabricksStatement) change.generateStatements(database)[0];

        assertEquals(List.of("a"), statement.getColumns().stream().map(ColumnConfig::getName).toList());
        assertNull(statement.getClusterBy());
    }

    @Test
    void generateStatementsSetsNeitherListWhenBothAreEmpty() {
        AlterClusterDatabricksStatement statement =
                (AlterClusterDatabricksStatement) change.generateStatements(database)[0];

        assertNull(statement.getColumns());
        assertNull(statement.getClusterBy());
    }

    @Test
    void nullFieldsExposeMutableEmptyLists() {
        change.setColumns(null);
        change.setClusterBy(null);

        assertTrue(change.getColumns().isEmpty());
        assertDoesNotThrow(() -> change.getColumns().add(column("late")));
        assertTrue(change.getClusterBy().isEmpty());
        assertDoesNotThrow(() -> change.getClusterBy().add(new NoneConfig()));
    }

    @Test
    void confirmationMessageContainsQualifiedTableName() {
        assertEquals("main.gold.orders successfully altered.", change.getConfirmationMessage());
    }

    @Test
    void serializedObjectNamespaceIsDatabricks() {
        assertEquals(NamespaceDetailsDatabricks.DATABRICKS_NAMESPACE, change.getSerializedObjectNamespace());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        AlterClusterDatabricksStatement statement =
                new AlterClusterDatabricksStatement("tbl", "cat", "sch");
        ColumnConfig column = column("a");
        NoneConfig none = new NoneConfig();

        statement.setColumns(List.of(column));
        statement.setClusterBy(List.of(none));

        assertEquals("tbl", statement.getTableName());
        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertSame(column, statement.getColumns().get(0));
        assertSame(none, statement.getClusterBy().get(0));
    }

    @Test
    void columnConfigSerializationContract() {
        ColumnConfig column = column("a");
        assertEquals("column", column.getSerializedObjectName());
        assertEquals("http://www.liquibase.org/xml/ns/databricks", column.getSerializedObjectNamespace());
        assertEquals("a", column.getName());
    }

    @Test
    void noneConfigSerializationContract() {
        NoneConfig none = new NoneConfig();
        none.setNone("true");
        assertEquals("clusterBy", none.getSerializedObjectName());
        assertEquals("http://www.liquibase.org/xml/ns/databricks", none.getSerializedObjectNamespace());
        assertEquals("true", none.getNone());
    }

    private static ColumnConfig column(String name) {
        ColumnConfig column = new ColumnConfig();
        column.setName(name);
        return column;
    }
}
