package liquibase.ext.databricks.sqlgenerator;

import liquibase.database.Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.change.alterTableProperties.AlterTablePropertiesChangeDatabricks;
import liquibase.ext.databricks.change.alterTableProperties.AlterTablePropertiesStatementDatabricks;
import liquibase.ext.databricks.change.alterTableProperties.SetExtendedTableProperties;
import liquibase.ext.databricks.change.alterTableProperties.UnsetExtendedTableProperties;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class AlterTablePropertiesGeneratorDatabricksTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    private static String only(Sql[] sqls) {
        assertEquals(1, sqls.length);
        return sqls[0].toSql();
    }

    @Test
    void changeValidationAndGeneratorStatements() {
        AlterTablePropertiesChangeDatabricks change = new AlterTablePropertiesChangeDatabricks();
        change.setCatalogName("main");
        change.setSchemaName("schema");
        change.setTableName("my_table");

        ValidationErrors noProperties = change.validate(database);
        assertTrue(noProperties.hasErrors());
        assertTrue(noProperties.getErrorMessages().get(0).contains("Alter Table Properties change require"));

        SetExtendedTableProperties set = new SetExtendedTableProperties();
        set.setTblProperties("'a'='b'");
        change.setSetExtendedTableProperties(set);
        assertFalse(change.validate(database).hasErrors());
        assertEquals("ALTER TABLE main.schema.my_table SET TBLPROPERTIES ('a'='b')",
                only(new AlterTablePropertiesGeneratorDatabricks().generateSql(
                        (AlterTablePropertiesStatementDatabricks) change.generateStatements(database)[0], database, null)));
        assertEquals("main.schema.my_table successfully altered.", change.getConfirmationMessage());

        // set wins over unset because of the else-if in the generator
        UnsetExtendedTableProperties unset = new UnsetExtendedTableProperties();
        unset.setTblProperties("'a'");
        change.setUnsetExtendedTableProperties(unset);
        assertEquals("ALTER TABLE main.schema.my_table SET TBLPROPERTIES ('a'='b')",
                only(new AlterTablePropertiesGeneratorDatabricks().generateSql(
                        (AlterTablePropertiesStatementDatabricks) change.generateStatements(database)[0], database, null)));

        change.setSetExtendedTableProperties(null);
        assertFalse(change.validate(database).hasErrors());
        assertEquals("ALTER TABLE main.schema.my_table UNSET TBLPROPERTIES ('a')",
                only(new AlterTablePropertiesGeneratorDatabricks().generateSql(
                        (AlterTablePropertiesStatementDatabricks) change.generateStatements(database)[0], database, null)));

        assertTrue(change.supports(database));
        assertFalse(change.supports(mock(Database.class)));
    }

    @Test
    void validatesAndGeneratesEmptyStatement() {
        AlterTablePropertiesStatementDatabricks statement =
                new AlterTablePropertiesStatementDatabricks("main", "schema", "my_table");
        AlterTablePropertiesGeneratorDatabricks generator = new AlterTablePropertiesGeneratorDatabricks();
        assertTrue(generator.validate(statement, database, null).hasErrors());
        assertEquals("ALTER TABLE main.schema.my_table",
                only(generator.generateSql(statement, database, null)));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.supports(statement, database));
    }
}
