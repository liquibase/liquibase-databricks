package liquibase.ext.databricks.change.alterViewProperties;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.change.alterTableProperties.SetExtendedTableProperties;
import liquibase.ext.databricks.change.alterTableProperties.UnsetExtendedTableProperties;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AlterViewPropertiesChangeDatabricksTest {

    private static final String SET_VALUE = "'delta.appendOnly' = 'true'";
    private static final String UNSET_VALUE = "'delta.appendOnly'";

    private AlterViewPropertiesChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new AlterViewPropertiesChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        change.setViewName("orders_view");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void validateFailsWhenNeitherSetNorUnsetIsProvided() {
        ValidationErrors errors = change.validate(database);

        assertTrue(errors.hasErrors());
        assertEquals(2, errors.getErrorMessages().size());
        assertEquals(
                "Alter View Properties change require setExtendedTableProperties or " +
                        "unsetExtendedTableProperties element, please add at least one option.",
                errors.getErrorMessages().get(1));
    }

    @Test
    void validatePassesWithOnlySetProperties() {
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        change.setSetExtendedTableProperties(set);

        ValidationErrors errors = change.validate(database);

        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void validatePassesWithOnlyUnsetProperties() {
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        change.setUnsetExtendedTableProperties(unset);

        ValidationErrors errors = change.validate(database);

        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void generateStatementsCopiesCatalogSchemaViewAndSetProperties() {
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        change.setSetExtendedTableProperties(set);

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        AlterViewPropertiesStatementDatabricks statement =
                assertInstanceOf(AlterViewPropertiesStatementDatabricks.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders_view", statement.getViewName());
        assertSame(set, statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void generateStatementsUsesUnsetWhenOnlyUnsetIsPresent() {
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        change.setUnsetExtendedTableProperties(unset);

        AlterViewPropertiesStatementDatabricks statement =
                (AlterViewPropertiesStatementDatabricks) change.generateStatements(database)[0];

        assertSame(unset, statement.getUnsetExtendedTableProperties());
        assertNull(statement.getSetExtendedTableProperties());
    }

    @Test
    void generateStatementsPrefersSetOverUnset() {
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        change.setSetExtendedTableProperties(set);
        change.setUnsetExtendedTableProperties(unset);

        AlterViewPropertiesStatementDatabricks statement =
                (AlterViewPropertiesStatementDatabricks) change.generateStatements(database)[0];

        assertSame(set, statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void confirmationMessageContainsQualifiedViewName() {
        assertEquals("main.gold.orders_view successfully altered.", change.getConfirmationMessage());
    }

    @Test
    void noPropertiesErrorMessageMentionsView() {
        assertEquals(
                "Alter View Properties change require setExtendedTableProperties or " +
                        "unsetExtendedTableProperties element, please add at least one option.",
                change.getNoPropertiesErrorMessage());
    }

    @Test
    void serializedObjectNamespaceIsDatabricks() {
        assertEquals("http://www.liquibase.org/xml/ns/databricks", change.getSerializedObjectNamespace());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        AlterViewPropertiesStatementDatabricks statement =
                new AlterViewPropertiesStatementDatabricks("cat", "sch", "view");
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();

        statement.setSetExtendedTableProperties(set);
        statement.setUnsetExtendedTableProperties(unset);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("view", statement.getViewName());
        assertSame(set, statement.getSetExtendedTableProperties());
        assertSame(unset, statement.getUnsetExtendedTableProperties());
    }

    @Test
    void viewNameGetterAndSetterRoundTrip() {
        change.setViewName("another_view");
        assertEquals("another_view", change.getViewName());
    }
}
