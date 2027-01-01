package liquibase.ext.databricks.change;

import liquibase.database.Database;
import liquibase.database.core.H2Database;
import liquibase.ext.databricks.change.alterTableProperties.AlterTablePropertiesStatementDatabricks;
import liquibase.ext.databricks.change.alterTableProperties.SetExtendedTableProperties;
import liquibase.ext.databricks.change.alterTableProperties.UnsetExtendedTableProperties;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the behaviour declared by {@link AbstractAlterPropertiesChangeDatabricks}: database support,
 * statement generation (set wins over unset), confirmation message formatting and the error message pattern.
 */
class AbstractAlterPropertiesChangeDatabricksTest {

    private static final String SET_VALUE = "'delta.appendOnly' = 'true'";
    private static final String UNSET_VALUE = "'delta.appendOnly'";

    /** Minimal concrete subclass that exposes the protected API for direct assertions. */
    private static class TestChange extends AbstractAlterPropertiesChangeDatabricks {

        @Override
        protected String getNoPropertiesErrorMessage() {
            return applySubjectToErrorPattern("Object");
        }

        @Override
        public String getConfirmationMessage() {
            return getConfirmationMessage("Object");
        }

        @Override
        public SqlStatement[] generateStatements(Database database) {
            return generateStatements(new AlterTablePropertiesStatementDatabricks(getCatalogName(), getSchemaName(), "tbl"));
        }
    }

    @Test
    void supportsDatabricksOnly() {
        TestChange change = new TestChange();
        assertTrue(change.supports(new DatabricksDatabase()));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void generateStatementsWithoutAnyPropertiesProducesStatementWithoutProperties() {
        TestChange change = new TestChange();
        change.setCatalogName("cat");
        change.setSchemaName("sch");

        SqlStatement[] statements = change.generateStatements(new DatabricksDatabase());

        assertEquals(1, statements.length);
        AlterTablePropertiesStatementDatabricks statement =
                assertInstanceOf(AlterTablePropertiesStatementDatabricks.class, statements[0]);
        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("tbl", statement.getTableName());
        assertNull(statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void generateStatementsCopiesSetExtendedTableProperties() {
        TestChange change = new TestChange();
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        change.setSetExtendedTableProperties(set);

        AlterTablePropertiesStatementDatabricks statement =
                (AlterTablePropertiesStatementDatabricks) change.generateStatements(new DatabricksDatabase())[0];

        assertSame(set, statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void generateStatementsCopiesUnsetExtendedTableProperties() {
        TestChange change = new TestChange();
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        change.setUnsetExtendedTableProperties(unset);

        AlterTablePropertiesStatementDatabricks statement =
                (AlterTablePropertiesStatementDatabricks) change.generateStatements(new DatabricksDatabase())[0];

        assertSame(unset, statement.getUnsetExtendedTableProperties());
        assertNull(statement.getSetExtendedTableProperties());
    }

    @Test
    void generateStatementsPrefersSetOverUnsetWhenBothArePresent() {
        TestChange change = new TestChange();
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties(SET_VALUE);
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties(UNSET_VALUE);
        change.setSetExtendedTableProperties(set);
        change.setUnsetExtendedTableProperties(unset);

        AlterTablePropertiesStatementDatabricks statement =
                (AlterTablePropertiesStatementDatabricks) change.generateStatements(new DatabricksDatabase())[0];

        assertSame(set, statement.getSetExtendedTableProperties());
        assertNull(statement.getUnsetExtendedTableProperties());
    }

    @Test
    void confirmationMessageUsesCatalogSchemaAndElementName() {
        TestChange change = new TestChange();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        assertEquals("main.gold.Object successfully altered.", change.getConfirmationMessage());
    }

    @Test
    void noPropertiesErrorMessageHasMessageFormatQuotesRemoved() {
        TestChange change = new TestChange();
        assertEquals(
                "Alter Object Properties change require setExtendedTableProperties or " +
                        "unsetExtendedTableProperties element, please add at least one option.",
                change.getNoPropertiesErrorMessage());
    }

    @Test
    void applySubjectToErrorPatternSubstitutesSubject() {
        TestChange change = new TestChange();
        assertEquals(
                "Alter Column Properties change require setExtendedTableProperties or " +
                        "unsetExtendedTableProperties element, please add at least one option.",
                change.applySubjectToErrorPattern("Column"));
    }

    @Test
    void serializedObjectNamespaceIsDatabricks() {
        assertEquals("http://www.liquibase.org/xml/ns/databricks", new TestChange().getSerializedObjectNamespace());
    }

    @Test
    void gettersRoundTripProperties() {
        TestChange change = new TestChange();
        SetExtendedTableProperties set = new SetExtendedTableProperties();
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();

        change.setCatalogName("cat");
        change.setSchemaName("sch");
        change.setSetExtendedTableProperties(set);
        change.setUnsetExtendedTableProperties(unset);

        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
        assertSame(set, change.getSetExtendedTableProperties());
        assertSame(unset, change.getUnsetExtendedTableProperties());
    }
}
