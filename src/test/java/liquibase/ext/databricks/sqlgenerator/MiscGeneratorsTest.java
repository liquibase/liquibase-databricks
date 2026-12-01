package liquibase.ext.databricks.sqlgenerator;

import liquibase.datatype.core.BigIntType;

import liquibase.statement.core.CreateTableStatement;

import liquibase.statement.core.DropForeignKeyConstraintStatement;

import liquibase.change.ColumnConfig;
import liquibase.database.Database;
import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.change.createTable.CreateTableStatementDatabricks;
import liquibase.ext.databricks.change.createTable.ExtendedTableProperties;
import liquibase.ext.databricks.change.createView.CreateViewStatementDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import liquibase.statement.core.AddAutoIncrementStatement;
import liquibase.statement.core.AddUniqueConstraintStatement;
import liquibase.statement.core.CreateViewStatement;
import liquibase.statement.core.GetViewDefinitionStatement;
import liquibase.statement.core.RenameTableStatement;
import liquibase.statement.core.RenameViewStatement;
import liquibase.statement.core.SetTableRemarksStatement;
import org.junit.jupiter.api.Test;


import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

/**
 * Path coverage for the remaining small generators and for the untested branches of
 * createTable/createView.
 */
class MiscGeneratorsTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    private static String only(Sql[] sqls) {
        assertEquals(1, sqls.length);
        return sqls[0].toSql();
    }

    @Test
    void addAutoIncrementSupportsPriorityAndValidation() {
        AddAutoIncrementGeneratorDatabricks generator = new AddAutoIncrementGeneratorDatabricks();
        AddAutoIncrementStatement statement = new AddAutoIncrementStatement("c", "s", "t", "col", "BIGINT", null, null, null, null);
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
        ValidationErrors errors = generator.validate(statement, database, null);
        assertTrue(errors.hasErrors());
        assertTrue(errors.getErrorMessages().get(0).contains("does not support adding AUTO_INCREMENT"));
    }

    @Test
    void addUniqueConstraintSupportsPriorityAndValidation() {
        AddUniqueConstraintGeneratorDatabricks generator = new AddUniqueConstraintGeneratorDatabricks();
        ColumnConfig column = new ColumnConfig();
        column.setName("col");
        AddUniqueConstraintStatement statement = new AddUniqueConstraintStatement("c", "s", "t", new ColumnConfig[]{column}, "uq");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
        ValidationErrors errors = generator.validate(statement, database, null);
        assertTrue(errors.hasErrors());
        assertTrue(errors.getErrorMessages().get(0).contains("does not support altering unique constraint"));
    }

    @Test
    void getViewDefinitionSupportsAndGeneratesDatabricksSql() {
        GetViewDefinitionGeneratorDatabricks generator = new GetViewDefinitionGeneratorDatabricks();
        GetViewDefinitionStatement statement = new GetViewDefinitionStatement("main", "schema", "my_view");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);

        assertEquals("SELECT view_definition FROM MAIN.INFORMATION_SCHEMA.VIEWS WHERE table_catalog = 'main' "
                + "AND table_schema = 'schema' AND table_name = 'my_view'",
                only(generator.generateSql(statement, database, null)));
    }

    @Test
    void renameTableSupportsAndGeneratesSql() {
        RenameTableGeneratorDatabricks generator = new RenameTableGeneratorDatabricks();
        RenameTableStatement statement = new RenameTableStatement("main", "schema", "old_t", "new_t");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
        assertEquals("ALTER TABLE main.schema.old_t RENAME TO new_t",
                only(generator.generateSql(statement, database, null)));
    }

    @Test
    void renameViewSupportsAndGeneratesSql() {
        RenameViewGeneratorDatabricks generator = new RenameViewGeneratorDatabricks();
        RenameViewStatement statement = new RenameViewStatement("main", "schema", "old_v", "new_v");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
        assertEquals("ALTER VIEW main.schema.old_v RENAME TO new_v",
                only(generator.generateSql(statement, database, null)));
    }

    @Test
    void generatorPrioritiesAndDropForeignKeySupportsBranches() {
        assertTrue(new AlterTablePropertiesGeneratorDatabricks().getPriority() > 0);
        assertTrue(new AlterViewPropertiesGeneratorDatabricks().getPriority() > 0);
        DropForeignKeyConstraintGeneratorDatabricks drop = new DropForeignKeyConstraintGeneratorDatabricks();
        assertTrue(drop.getPriority() > 0);
        DropForeignKeyConstraintStatement statement =
                new DropForeignKeyConstraintStatement("main", "schema", "my_table", "fk");
        assertTrue(drop.supports(statement, database));
        assertFalse(drop.supports(statement, mock(Database.class)));
    }

    @Test
    void setTableRemarksSupportsTrimsAndEscapes() {
        SetTableRemarksGeneratorDatabricks generator = new SetTableRemarksGeneratorDatabricks();
        SetTableRemarksStatement statement = new SetTableRemarksStatement("main", "schema", "my_table", "  it's ok  ");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
        assertEquals("COMMENT ON TABLE main.schema.my_table IS 'it\\'s ok'",
                only(generator.generateSql(statement, database, null)));

        SetTableRemarksStatement nullRemarks = new SetTableRemarksStatement("main", "schema", "my_table", null);
        assertEquals("COMMENT ON TABLE main.schema.my_table IS ''",
                only(generator.generateSql(nullRemarks, database, null)));
    }

    // ------------------------------------------------------------- createView

    @Test
    void createViewFullDefinitionReplacementAndTblProperties() {
        CreateViewGeneratorDatabricks generator = new CreateViewGeneratorDatabricks();
        CreateViewStatementDatabricks statement =
                new CreateViewStatementDatabricks("main", "schema", "my_view", "SELECT * FROM t", false);
        statement.setFullDefinition(true);
        String full = only(generator.generateSql(statement, database, null));
        assertFalse(full.contains("CREATE VIEW main.schema.my_view AS"));
        assertTrue(full.contains("SELECT * FROM t"), full);

        statement.setFullDefinition(false);
        CreateViewStatementDatabricks replaceStatement =
                new CreateViewStatementDatabricks("main", "schema", "my_view", "SELECT * FROM t", true);
        String replace = only(generator.generateSql(replaceStatement, database, null));
        assertTrue(replace.startsWith("CREATE OR REPLACE VIEW main.schema.my_view AS "), replace);

        CreateViewStatementDatabricks alreadyReplace =
                new CreateViewStatementDatabricks("main", "schema", "my_view", "CREATE OR REPLACE VIEW v AS SELECT 1", true);
        String already = only(generator.generateSql(alreadyReplace, database, null));
        assertTrue(already.toUpperCase().contains("OR REPLACE"));

        statement.setTblProperties("'k'='v'");
        String withProps = only(generator.generateSql(statement, database, null));
        assertTrue(withProps.contains(" TBLPROPERTIES ('k'='v') AS "), withProps);

        CreateViewStatementDatabricks propsInQuery =
                new CreateViewStatementDatabricks("main", "schema", "my_view", "SELECT * FROM t TBLPROPERTIES('x'='y')", false);
        propsInQuery.setTblProperties("'k'='v'");
        String noDuplicate = only(generator.generateSql(propsInQuery, database, null));
        assertFalse(noDuplicate.contains(" TBLPROPERTIES ('k'='v') AS "), noDuplicate);

        CreateViewStatement plain = new CreateViewStatement("main", "schema", "v", "SELECT 1", false);
        assertFalse(generator.supports(plain, mock(Database.class)));
        String plainSql = only(generator.generateSql(plain, database, null));
        assertTrue(plainSql.contains("SELECT 1"));
    }

    @Test
    void createViewEmptyTblPropertiesAndPriorityAndSupports() {
        CreateViewGeneratorDatabricks generator = new CreateViewGeneratorDatabricks();
        CreateViewStatementDatabricks statement =
                new CreateViewStatementDatabricks("main", "schema", "v", "SELECT 1", false);
        statement.setTblProperties("");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
        assertFalse(only(generator.generateSql(statement, database, null)).contains("TBLPROPERTIES"));
    }

    // ------------------------------------------------------------ createTable

    @Test
    void createTableGeneratorSupportsPriorityAndValidatesColumns() {
        CreateTableGeneratorDatabricks generator = new CreateTableGeneratorDatabricks();
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "schema", "my_table");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);

        assertFalse(generator.validate(statement, database, null).hasErrors());

        statement.setClusterColumns("a");
        statement.setPartitionColumns("b");
        ValidationErrors errors = generator.validate(statement, database, null);
        assertTrue(errors.hasErrors());
        assertTrue(errors.getErrorMessages().get(0).contains("does not supported creating tables"));
    }

    @Test
    void createTableGeneratorPassesThroughCoreStatementAndCoversNoFormatBranch() {
        CreateTableGeneratorDatabricks generator = new CreateTableGeneratorDatabricks();
        CreateTableStatement core =
                new CreateTableStatement("main", "schema", "my_table");
        core.addColumn("id", new BigIntType());
        String sql = only(generator.generateSql(core, database, null));
        assertTrue(sql.startsWith("CREATE TABLE main.schema.my_table"), sql);
        assertFalse(sql.contains("TBLPROPERTIES"), sql);
    }

    @Test
    void createTableGeneratorDefaultPropertiesHaveExactOrdering() {
        CreateTableGeneratorDatabricks generator = new CreateTableGeneratorDatabricks();
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "schema", "my_table");
        statement.setClusterColumns((String) null);
        statement.setPartitionColumns((String) null);

        assertEquals("CREATE TABLE main.schema.my_table () USING delta "
                        + "TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported', "
                        + "'delta.columnMapping.mode' = 'name', 'delta.enableDeletionVectors' = true)",
                only(generator.generateSql(statement, database, null)));
    }

    @Test
    void createTableGeneratorAppendsCustomPropertiesWithComma() {
        CreateTableGeneratorDatabricks generator = new CreateTableGeneratorDatabricks();
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "schema", "my_table");
        statement.setClusterColumns((String) null);
        statement.setPartitionColumns((String) null);
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTblProperties("'x' = 'y'");
        statement.setExtendedTableProperties(properties);

        assertEquals("CREATE TABLE main.schema.my_table () USING delta "
                        + "TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported', "
                        + "'delta.columnMapping.mode' = 'name', 'delta.enableDeletionVectors' = true, 'x' = 'y')",
                only(generator.generateSql(statement, database, null)));
    }

    @Test
    void createTableGeneratorPropertyMergeEdgeCases() {
        CreateTableGeneratorDatabricks generator = new CreateTableGeneratorDatabricks();
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "schema", "my_table");
        statement.setClusterColumns((String) null);
        statement.setPartitionColumns((String) null);
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTblProperties("'no.equals' , , 'blank'= , 'null.value'=null, "
                + "'delta.columnMapping.mode' = custom, 'x' = 'y'");
        statement.setExtendedTableProperties(properties);

        String sql = only(generator.generateSql(statement, database, null));

        assertFalse(sql.contains("'no.equals'"), sql);
        assertTrue(sql.contains("'blank' = "), sql);
        assertFalse(sql.contains("'null.value'"), sql);
        assertTrue(sql.contains("'delta.columnMapping.mode' = custom"), sql);
        assertTrue(sql.contains("'x' = 'y'"), sql);
        assertTrue(sql.contains("USING delta"), sql);

        statement.setTableFormat("parquet");
        assertTrue(only(generator.generateSql(statement, database, null)).contains("USING parquet"));

        statement.setTableLocation("/tmp/t");
        assertTrue(only(generator.generateSql(statement, database, null)).contains("LOCATION '/tmp/t'"));

        ExtendedTableProperties extendedLocation = new ExtendedTableProperties();
        extendedLocation.setTableLocation("/tmp/from-props");
        statement.setTableLocation(null);
        statement.setExtendedTableProperties(extendedLocation);
        assertTrue(only(generator.generateSql(statement, database, null)).contains("LOCATION '/tmp/from-props'"));

        statement.setClusterColumns("a, b");
        assertTrue(only(generator.generateSql(statement, database, null)).contains("CLUSTER BY (a, b)"));
        statement.setClusterColumns((String) null);
        statement.setPartitionColumns("p1, p2");
        assertTrue(only(generator.generateSql(statement, database, null)).contains("PARTITIONED BY (p1, p2)"));
    }
}
