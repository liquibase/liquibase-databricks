package liquibase.ext.databricks.diff.output.changelog;

import liquibase.change.Change;
import liquibase.change.ColumnConfig;
import liquibase.change.core.CreateTableChange;
import liquibase.database.Database;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGenerator;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.ext.databricks.change.createTable.CreateTableChangeDatabricks;
import liquibase.ext.databricks.change.createTable.ExtendedTableProperties;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.structure.core.Column;
import liquibase.structure.core.DataType;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link MissingTableChangeGeneratorDatabricks}.
 */
class MissingTableChangeGeneratorDatabricksTest {

    private final DatabricksDatabase databricks = new DatabricksDatabase();
    private final ChangeGeneratorChain chain = mock(ChangeGeneratorChain.class);
    private final DiffOutputControl control = new DiffOutputControl();

    private Table tableWithColumns() {
        Table table = new Table("cat", "sch", "tbl");
        Column id = new Column("id");
        id.setType(new DataType("INT"));
        table.addColumn(id);
        Column name = new Column("name");
        name.setType(new DataType("STRING"));
        table.addColumn(name);
        return table;
    }

    private Change[] fix(Table table, DiffOutputControl diffControl) {
        return new MissingTableChangeGeneratorDatabricks()
                .fixMissing(table, diffControl, databricks, databricks, chain);
    }

    // ---------------------------------------------------------------- getPriority

    @Test
    void databricksTableUsesDatabasePriority() {
        assertEquals(ChangeGenerator.PRIORITY_DATABASE,
                new MissingTableChangeGeneratorDatabricks().getPriority(Table.class, databricks));
    }

    @Test
    void unsupportedTypeOrDatabaseReturnsNone() {
        MissingTableChangeGeneratorDatabricks generator = new MissingTableChangeGeneratorDatabricks();
        Database otherDatabase = mock(Database.class);

        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(View.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Column.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Table.class, otherDatabase));
    }

    // ---------------------------------------------------------------- fixMissing

    @Test
    void missingTableWithoutExtendedAttributesProducesPlainDatabricksCreateTableChange() {
        Table table = tableWithColumns();
        table.setRemarks("table remarks");

        Change[] changes = fix(table, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof CreateTableChangeDatabricks);
        CreateTableChangeDatabricks change = (CreateTableChangeDatabricks) changes[0];
        assertEquals("tbl", change.getTableName());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
        assertEquals("table remarks", change.getRemarks());
        assertNull(change.getTableType());
        assertNull(change.getTablespace());
        assertNull(change.getIfNotExists());
        assertNull(change.getRowDependencies());
        assertNull(change.getExtendedTableProperties());
        assertEquals(2, change.getColumns().size());
        assertEquals("id", change.getColumns().get(0).getName());
        assertEquals("INT", change.getColumns().get(0).getType());
        assertEquals("name", change.getColumns().get(1).getName());
        assertEquals("STRING", change.getColumns().get(1).getType());
    }

    @Test
    void tblPropertiesAreFilteredAndCopiedToExtendedTableProperties() {
        Table table = tableWithColumns();
        table.setAttribute("tblProperties", "'owner'='team-a',delta.internalFlag=true,'retention'='7 days'");

        Change[] changes = fix(table, control);

        CreateTableChangeDatabricks change = (CreateTableChangeDatabricks) changes[0];
        ExtendedTableProperties extended = change.getExtendedTableProperties();
        assertNotNull(extended);
        assertNull(extended.getTableFormat());
        assertNull(extended.getTableLocation());
        assertNull(extended.getClusterColumns());
        assertNull(extended.getPartitionColumns());
        Set<String> actualProperties = new TreeSet<>(Arrays.asList(extended.getTblProperties().split(",")));
        assertEquals(new TreeSet<>(Arrays.asList("'owner'='team-a'", "'retention'='7 days'")), actualProperties);
    }

    @Test
    void fullyFilteredTblPropertiesProduceNoExtendedTableProperties() {
        Table table = tableWithColumns();
        table.setAttribute("tblProperties", "delta.internalFlag=true,delta.columnMapping.maxColumnId=12");
        table.setAttribute("tblProperties", "delta.internalFlag=true");

        Change[] changes = fix(table, control);

        assertNull(((CreateTableChangeDatabricks) changes[0]).getExtendedTableProperties());
    }

    @Test
    void emptyTblPropertiesProduceNoExtendedTableProperties() {
        Table table = tableWithColumns();
        table.setAttribute("tblProperties", "");

        Change[] changes = fix(table, control);

        assertNull(((CreateTableChangeDatabricks) changes[0]).getExtendedTableProperties());
    }

    @Test
    void clusteringColumnsOnlyProduceExtendedTableProperties() {
        Table table = tableWithColumns();
        table.setAttribute("clusteringColumns", "id,name");

        Change[] changes = fix(table, control);

        ExtendedTableProperties extended = ((CreateTableChangeDatabricks) changes[0]).getExtendedTableProperties();
        assertNotNull(extended);
        assertEquals("id,name", extended.getClusterColumns());
        assertNull(extended.getPartitionColumns());
        assertNull(extended.getTblProperties());
        assertNull(extended.getTableFormat());
        assertNull(extended.getTableLocation());
    }

    @Test
    void partitionColumnsOnlyProduceExtendedTableProperties() {
        Table table = tableWithColumns();
        table.setAttribute("partitionColumns", "created_at");

        Change[] changes = fix(table, control);

        ExtendedTableProperties extended = ((CreateTableChangeDatabricks) changes[0]).getExtendedTableProperties();
        assertNotNull(extended);
        assertEquals("created_at", extended.getPartitionColumns());
        assertNull(extended.getClusterColumns());
        assertNull(extended.getTblProperties());
    }

    @Test
    void allExtendedAttributesProducePopulatedExtendedTableProperties() {
        Table table = tableWithColumns();
        table.setAttribute("tblProperties", "'owner'='team-a',delta.internalFlag=true");
        table.setAttribute("clusteringColumns", "id");
        table.setAttribute("partitionColumns", "name");

        Change[] changes = fix(table, control);

        ExtendedTableProperties extended = ((CreateTableChangeDatabricks) changes[0]).getExtendedTableProperties();
        assertNotNull(extended);
        assertEquals("'owner'='team-a'", extended.getTblProperties());
        assertEquals("id", extended.getClusterColumns());
        assertEquals("name", extended.getPartitionColumns());
        assertNull(extended.getTableFormat());
        assertNull(extended.getTableLocation());
    }

    @Test
    void catalogAndSchemaAreOmittedWhenControlFlagsAreFalse() {
        Table table = tableWithColumns();
        table.setAttribute("clusteringColumns", "id");
        DiffOutputControl noNames = new DiffOutputControl(false, false, false, null);

        Change[] changes = fix(table, noNames);

        CreateTableChangeDatabricks change = (CreateTableChangeDatabricks) changes[0];
        assertNull(change.getCatalogName());
        assertNull(change.getSchemaName());
        assertNotNull(change.getExtendedTableProperties());
    }

    @Test
    void catalogOnlyAndSchemaOnlyControlsAreRespected() {
        Table table = tableWithColumns();

        DiffOutputControl catalogOnly = new DiffOutputControl(true, false, false, null);
        CreateTableChangeDatabricks catalogChange = (CreateTableChangeDatabricks) fix(table, catalogOnly)[0];
        assertEquals("cat", catalogChange.getCatalogName());
        assertNull(catalogChange.getSchemaName());

        DiffOutputControl schemaOnly = new DiffOutputControl(false, true, false, null);
        CreateTableChangeDatabricks schemaChange = (CreateTableChangeDatabricks) fix(table, schemaOnly)[0];
        assertNull(schemaChange.getCatalogName());
        assertEquals("sch", schemaChange.getSchemaName());
    }

    // ---------------------------------------------------------------- private copy helper

    @Test
    void privateCreateTableChangeCopierPreservesEveryField() throws Exception {
        CreateTableChange temp = new CreateTableChange();
        temp.setTableName("copied-table");
        temp.setCatalogName("copied-catalog");
        temp.setSchemaName("copied-schema");
        temp.setTableType("GLOBAL TEMPORARY");
        temp.setTablespace("copied-tablespace");
        temp.setRemarks("copied remarks");
        temp.setIfNotExists(true);
        temp.setRowDependencies(true);
        List<ColumnConfig> columns = new ArrayList<>();
        ColumnConfig columnConfig = new ColumnConfig();
        columnConfig.setName("id");
        columnConfig.setType("INT");
        columns.add(columnConfig);
        temp.setColumns(columns);
        ExtendedTableProperties extended = new ExtendedTableProperties(
                "DELTA", "s3://bucket/location", "'owner'='team-a'", "id", "created_at");

        Method method = MissingTableChangeGeneratorDatabricks.class.getDeclaredMethod(
                "getCreateTableChangeDatabricks", ExtendedTableProperties.class, Change[].class);
        method.setAccessible(true);
        CreateTableChangeDatabricks result = (CreateTableChangeDatabricks) method.invoke(
                new MissingTableChangeGeneratorDatabricks(), extended, new Change[]{temp});

        assertSame(columns, result.getColumns());
        assertEquals("copied-table", result.getTableName());
        assertEquals("copied-catalog", result.getCatalogName());
        assertEquals("copied-schema", result.getSchemaName());
        assertEquals("GLOBAL TEMPORARY", result.getTableType());
        assertEquals("copied-tablespace", result.getTablespace());
        assertEquals("copied remarks", result.getRemarks());
        assertEquals(Boolean.TRUE, result.getIfNotExists());
        assertEquals(Boolean.TRUE, result.getRowDependencies());
        assertSame(extended, result.getExtendedTableProperties());
    }

    @Test
    void createCreateTableChangeFactoryReturnsDatabricksSubclass() {
        CreateTableChange change = new ExposingGenerator().createTableChange();

        assertNotNull(change);
        assertTrue(change instanceof CreateTableChangeDatabricks);
    }

    private static final class ExposingGenerator extends MissingTableChangeGeneratorDatabricks {
        private CreateTableChange createTableChange() {
            return createCreateTableChange();
        }
    }
}
