package liquibase.ext.databricks.change.createTable;

import liquibase.change.ColumnConfig;
import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Branch coverage for every duplicate-property condition in
 * {@link CreateTableChangeDatabricks#validate(liquibase.database.Database)} plus the
 * partition/cluster collision.
 */
class CreateTableChangeDatabricksValidationTest {

    private static final String DOUBLE_INIT_ERROR =
            "Double initialization of extended table properties is not allowed. " +
                    "Please avoid using both EXT createTable attributes and Databricks specific " +
                    "extendedTableProperties element. Element databricks:extendedTableProperties is " +
                    "preferred way to set databricks specific configurations.";
    private static final String COLLISION_ERROR =
            "Databricks does not support CLUSTER columns AND PARTITION BY columns, please pick one.";

    private CreateTableChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = validChange();
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void validatePassesForValidChangeWithoutExtendedProperties() {
        ValidationErrors errors = change.validate(database);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void duplicateTableFormatIsRejected() {
        change.setTableFormat("delta");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTableFormat("delta");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertEquals(List.of(DOUBLE_INIT_ERROR), errors.getErrorMessages());
    }

    @Test
    void duplicateTableLocationIsRejected() {
        change.setTableLocation("/tmp/table");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTableLocation("/tmp/table");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertEquals(List.of(DOUBLE_INIT_ERROR), errors.getErrorMessages());
    }

    @Test
    void duplicateClusterColumnsIsRejected() {
        change.setClusterColumns("a");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setClusterColumns("b");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertEquals(List.of(DOUBLE_INIT_ERROR), errors.getErrorMessages());
    }

    @Test
    void duplicatePartitionColumnsIsRejected() {
        change.setPartitionColumns("a");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setPartitionColumns("b");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertEquals(List.of(DOUBLE_INIT_ERROR), errors.getErrorMessages());
    }

    @Test
    void extendedPropertiesAloneWithoutDuplicatesAreAccepted() {
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTableFormat("delta");
        properties.setTableLocation("/tmp/table");
        properties.setClusterColumns("a");
        properties.setTblProperties("'x'='y'");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void topLevelPropertyWithoutMatchingExtendedPropertyIsNotADuplicate() {
        change.setTableFormat("delta");
        change.setTableLocation("/tmp/table");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setClusterColumns("a");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void clusterAndPartitionCollisionIsRejected() {
        change.setClusterColumns("a");
        change.setPartitionColumns("b");

        ValidationErrors errors = change.validate(database);

        assertEquals(List.of(COLLISION_ERROR), errors.getErrorMessages());
    }

    @Test
    void collisionAndDuplicatePropertyReportBothErrorsInOrder() {
        change.setPartitionColumns("a");
        change.setClusterColumns("b");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setPartitionColumns("c");
        change.setExtendedTableProperties(properties);

        ValidationErrors errors = change.validate(database);

        assertEquals(List.of(COLLISION_ERROR, DOUBLE_INIT_ERROR), errors.getErrorMessages());
    }

    @Test
    void generateCreateTableStatementWithExtendedPropertiesCopiesAllFieldsAndKeepsReference() {
        ExtendedTableProperties properties = new ExtendedTableProperties(
                "delta", "/tmp/table", "'x'='y'", "c1, c2", "p1,p2");
        change.setExtendedTableProperties(properties);

        CreateTableStatementDatabricks statement =
                (CreateTableStatementDatabricks) change.generateCreateTableStatement();

        assertSame(properties, statement.getExtendedTableProperties());
        assertEquals("delta", statement.getTableFormat());
        assertEquals("/tmp/table", statement.getTableLocation());
        assertEquals(List.of("c1", "c2"), statement.getClusterColumns());
        assertEquals(List.of("p1", "p2"), statement.getPartitionColumns());
    }

    @Test
    void generateCreateTableStatementWithoutExtendedPropertiesCopiesTopLevelFields() {
        change.setTableFormat("delta");
        change.setTableLocation("/tmp/table");
        change.setClusterColumns("c1, c2");
        change.setPartitionColumns(null);

        CreateTableStatementDatabricks statement =
                (CreateTableStatementDatabricks) change.generateCreateTableStatement();

        assertEquals(null, statement.getExtendedTableProperties());
        assertEquals("delta", statement.getTableFormat());
        assertEquals("/tmp/table", statement.getTableLocation());
        assertEquals(List.of("c1", "c2"), statement.getClusterColumns());
        assertEquals(List.of(), statement.getPartitionColumns());
    }

    @Test
    void generateCreateTableStatementPrefersExtendedPropertiesWhenBothAreSet() {
        change.setTableFormat("top-level");
        change.setTableLocation("top-level-location");
        change.setClusterColumns("top-level-column");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTableFormat("extended");
        properties.setTableLocation("extended-location");
        properties.setClusterColumns("extended-column");
        change.setExtendedTableProperties(properties);

        CreateTableStatementDatabricks statement =
                (CreateTableStatementDatabricks) change.generateCreateTableStatement();

        assertEquals("extended", statement.getTableFormat());
        assertEquals("extended-location", statement.getTableLocation());
        assertEquals(List.of("extended-column"), statement.getClusterColumns());
    }

    @Test
    void extendedTablePropertiesGetterAndSetterRoundTrip() {
        ExtendedTableProperties properties = new ExtendedTableProperties();
        change.setExtendedTableProperties(properties);
        assertSame(properties, change.getExtendedTableProperties());
    }

    @Test
    void serializedObjectNamespaceComesFromCoreCreateTableChange() {
        // CreateTableChangeDatabricks does not override getSerializedObjectNamespace().
        assertEquals("http://www.liquibase.org/xml/ns/dbchangelog", change.getSerializedObjectNamespace());
    }

    private static CreateTableChangeDatabricks validChange() {
        CreateTableChangeDatabricks result = new CreateTableChangeDatabricks();
        result.setCatalogName("main");
        result.setSchemaName("gold");
        result.setTableName("orders");
        ColumnConfig column = new ColumnConfig();
        column.setName("id");
        column.setType("INT");
        result.setColumns(Collections.singletonList(column));
        return result;
    }
}
