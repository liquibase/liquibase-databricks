package liquibase.ext.databricks.change.createView;

import liquibase.database.core.H2Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.ext.databricks.parser.NamespaceDetailsDatabricks;
import liquibase.statement.SqlStatement;
import liquibase.statement.core.CreateViewStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CreateViewChangeDatabricksTest {

    private static final String TBL_PROPERTIES = "'delta.appendOnly' = 'true'";

    private CreateViewChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new CreateViewChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("gold");
        change.setViewName("orders_view");
        change.setSelectQuery("SELECT * FROM orders");
        change.setTblProperties(TBL_PROPERTIES);
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void createViewStatementBuildsDatabricksStatementWithTblProperties() {
        CreateViewStatementDatabricks statement = (CreateViewStatementDatabricks)
                change.createViewStatement("cat", "sch", "view", "SELECT 1", true);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("view", statement.getViewName());
        assertEquals("SELECT 1", statement.getSelectQuery());
        assertTrue(statement.isReplaceIfExists());
        assertEquals(TBL_PROPERTIES, statement.getTblProperties());
    }

    @Test
    void createViewStatementWithNullTblPropertiesKeepsNull() {
        change.setTblProperties(null);

        CreateViewStatementDatabricks statement = (CreateViewStatementDatabricks)
                change.createViewStatement("cat", "sch", "view", "SELECT 1", false);

        assertNull(statement.getTblProperties());
        assertFalse(statement.isReplaceIfExists());
    }

    @Test
    void generateStatementsUsesTheDatabricksCreateViewStatement() {
        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(1, statements.length);
        CreateViewStatementDatabricks statement =
                assertInstanceOf(CreateViewStatementDatabricks.class, statements[0]);
        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders_view", statement.getViewName());
        assertEquals("SELECT * FROM orders", statement.getSelectQuery());
        assertEquals(TBL_PROPERTIES, statement.getTblProperties());
    }

    @Test
    void validateRequiresViewName() {
        CreateViewChangeDatabricks empty = new CreateViewChangeDatabricks();

        ValidationErrors errors = empty.validate(database);

        assertTrue(errors.hasErrors());
        assertTrue(errors.getErrorMessages().contains("viewName is required for createView on databricks"));
    }

    @Test
    void validatePassesForCompleteChange() {
        ValidationErrors errors = change.validate(database);
        assertFalse(errors.hasErrors(), errors.getErrorMessages().toString());
    }

    @Test
    void serializedObjectNamespaceIsDatabricks() {
        assertEquals(NamespaceDetailsDatabricks.DATABRICKS_NAMESPACE,
                change.getSerializedObjectNamespace());
    }

    @Test
    void tblPropertiesGetterAndSetterRoundTrip() {
        assertEquals(TBL_PROPERTIES, change.getTblProperties());
        change.setTblProperties("'a'='b'");
        assertEquals("'a'='b'", change.getTblProperties());
    }

    @Test
    void createViewStatementDatabricksConstructorAndAccessors() {
        CreateViewStatementDatabricks statement =
                new CreateViewStatementDatabricks("cat", "sch", "view", "SELECT 1", true);
        statement.setTblProperties(TBL_PROPERTIES);

        assertEquals("cat", statement.getCatalogName());
        assertEquals("sch", statement.getSchemaName());
        assertEquals("view", statement.getViewName());
        assertEquals("SELECT 1", statement.getSelectQuery());
        assertTrue(statement.isReplaceIfExists());
        assertEquals(TBL_PROPERTIES, statement.getTblProperties());

        CreateViewStatement core = statement;
        assertEquals("view", core.getViewName());
    }

    @Test
    void viewNameGetterAndSetterRoundTrip() {
        change.setViewName("other_view");
        assertEquals("other_view", change.getViewName());
    }
}
