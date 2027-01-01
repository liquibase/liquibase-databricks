package liquibase.ext.databricks.change.alterTableProperties;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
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

class AlterTablePropertiesChangeDatabricksTest {

    private static final String SET_VALUE = "'delta.appendOnly' = 'true'";
    private static final String UNSET_VALUE = "'delta.appendOnly'";

    private AlterTablePropertiesChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new AlterTablePropertiesChangeDatabricks();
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
    void validateFailsWhenNeitherSetNorUnsetIsProvided() {
        ValidationErrors errors = change.validate(database);

        assertTrue(errors.hasErrors());
        // One error comes from the SQL generator, one from the change itself.
        assertEquals(2, errors.getErrorMessages().size());
        assertEquals(
                "Alter Table Properties change require setExtendedTableProperties or " +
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
    void generateStatementsCopiesCatalogSchemaTableAndProperties() {
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        change.setSetExtendedTableProperties(set);

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        AlterTablePropertiesStatementDatabricks statement =
                assertInstanceOf(AlterTablePropertiesStatementDatabricks.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
        assertSame(set, statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void generateStatementsUsesUnsetWhenOnlyUnsetIsPresent() {
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        change.setUnsetExtendedTableProperties(unset);

        AlterTablePropertiesStatementDatabricks statement =
                (AlterTablePropertiesStatementDatabricks) change.generateStatements(database)[0];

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

        AlterTablePropertiesStatementDatabricks statement =
                (AlterTablePropertiesStatementDatabricks) change.generateStatements(database)[0];

        assertSame(set, statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void confirmationMessageContainsQualifiedTableName() {
        assertEquals("main.gold.orders successfully altered.", change.getConfirmationMessage());
    }

    @Test
    void noPropertiesErrorMessageMentionsTable() {
        assertEquals(
                "Alter Table Properties change require setExtendedTableProperties or " +
                        "unsetExtendedTableProperties element, please add at least one option.",
                change.getNoPropertiesErrorMessage());
    }

    @Test
    void serializedObjectNamespaceIsDatabricks() {
        assertEquals("http://www.liquibase.org/xml/ns/databricks", change.getSerializedObjectNamespace());
    }

    @Test
    void statementGettersAndSettersRoundTrip() {
        AlterTablePropertiesStatementDatabricks statement =
                new AlterTablePropertiesStatementDatabricks("cat", "sch", "tbl");
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();

        statement.setSetExtendedTableProperties(set);
        statement.setUnsetExtendedTableProperties(unset);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertSame(set, statement.getSetExtendedTableProperties());
        assertSame(unset, statement.getUnsetExtendedTableProperties());
    }

    @Test
    void serializableSetAndUnsetObjectsHaveDatabricksNamespaceAndNames() {
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        assertEquals("setExtendedTableProperties", set.getSerializedObjectName());
        assertEquals("http://www.liquibase.org/xml/ns/databricks", set.getSerializedObjectNamespace());
        assertEquals(SET_VALUE, set.getTblProperties());

        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        assertEquals("unsetExtendedTableProperties", unset.getSerializedObjectName());
        assertEquals("http://www.liquibase.org/xml/ns/databricks", unset.getSerializedObjectNamespace());
        assertEquals(UNSET_VALUE, unset.getTblProperties());
    }

    @Test
    void tableNameGetterAndSetterRoundTrip() {
        change.setTableName("another");
        assertEquals("another", change.getTableName());
    }
}
