package liquibase.ext.databricks.sqlgenerator;

import liquibase.database.Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.change.alterTableProperties.SetExtendedTableProperties;
import liquibase.ext.databricks.change.alterTableProperties.UnsetExtendedTableProperties;
import liquibase.ext.databricks.change.alterViewProperties.AlterViewPropertiesChangeDatabricks;
import liquibase.ext.databricks.change.alterViewProperties.AlterViewPropertiesStatementDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class AlterViewPropertiesGeneratorDatabricksTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    private static String only(Sql[] sqls) {
        assertEquals(1, sqls.length);
        return sqls[0].toSql();
    }

    @Test
    void changeValidationAndGeneratorStatements() {
        AlterViewPropertiesChangeDatabricks change = new AlterViewPropertiesChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("schema");
        change.setViewName("view");

        ValidationErrors noProperties = change.validate(database);
        assertTrue(noProperties.hasErrors());
        assertTrue(noProperties.getErrorMessages().get(0).contains("Alter View Properties change require"));

        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties("'v'='1'");
        change.setSetExtendedTableProperties(set);
        assertEquals("ALTER VIEW main.schema.view SET TBLPROPERTIES ('v'='1')",
                only(new AlterViewPropertiesGeneratorDatabricks().generateSql(
                        (AlterViewPropertiesStatementDatabricks) change.generateStatements(database)[0], database, null)));
        assertEquals("main.schema.view successfully altered.", change.getConfirmationMessage());

        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties("'v'");
        change.setSetExtendedTableProperties(null);
        change.setUnsetExtendedTableProperties(unset);
        assertEquals("ALTER VIEW main.schema.view UNSET TBLPROPERTIES ('v')",
                only(new AlterViewPropertiesGeneratorDatabricks().generateSql(
                        (AlterViewPropertiesStatementDatabricks) change.generateStatements(database)[0], database, null)));

        assertTrue(change.supports(database));
    }

    @Test
    void validatesAndGeneratesEmptyStatement() {
        AlterViewPropertiesStatementDatabricks statement =
                new AlterViewPropertiesStatementDatabricks("main", "schema", "view");
        AlterViewPropertiesGeneratorDatabricks generator = new AlterViewPropertiesGeneratorDatabricks();
        assertTrue(generator.validate(statement, database, null).hasErrors());
        assertEquals("ALTER VIEW main.schema.view",
                only(generator.generateSql(statement, database, null)));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.supports(statement, database));
    }
}
