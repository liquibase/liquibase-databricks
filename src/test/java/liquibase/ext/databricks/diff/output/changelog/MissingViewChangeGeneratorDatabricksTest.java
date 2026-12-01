package liquibase.ext.databricks.diff.output.changelog;

import liquibase.change.Change;
import liquibase.change.core.CreateViewChange;
import liquibase.change.core.SetColumnRemarksChange;
import liquibase.database.Database;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGenerator;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.ext.databricks.change.createView.CreateViewChangeDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.structure.core.Column;
import liquibase.structure.core.DataType;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link MissingViewChangeGeneratorDatabricks}.
 */
class MissingViewChangeGeneratorDatabricksTest {

    private final DatabricksDatabase databricks = new DatabricksDatabase();
    private final ChangeGeneratorChain chain = mock(ChangeGeneratorChain.class);
    private final DiffOutputControl control = new DiffOutputControl();

    private View view(String definition) {
        View view = new View("cat", "sch", "v");
        view.setDefinition(definition);
        return view;
    }

    private Change[] fix(View view, DiffOutputControl diffControl) {
        return new MissingViewChangeGeneratorDatabricks()
                .fixMissing(view, diffControl, databricks, databricks, chain);
    }

    // ---------------------------------------------------------------- getPriority

    @Test
    void databricksViewUsesDatabasePriority() {
        assertEquals(ChangeGenerator.PRIORITY_DATABASE,
                new MissingViewChangeGeneratorDatabricks().getPriority(View.class, databricks));
    }

    @Test
    void unsupportedTypeOrDatabaseReturnsNone() {
        MissingViewChangeGeneratorDatabricks generator = new MissingViewChangeGeneratorDatabricks();
        Database otherDatabase = mock(Database.class);

        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Table.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Column.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(View.class, otherDatabase));
    }

    // ---------------------------------------------------------------- fixMissing

    @Test
    void missingViewProducesDatabricksCreateViewChange() {
        View view = view("select id from source_table");
        view.setRemarks("view remarks");

        Change[] changes = fix(view, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof CreateViewChangeDatabricks);
        CreateViewChangeDatabricks change = (CreateViewChangeDatabricks) changes[0];
        assertEquals("v", change.getViewName());
        assertEquals("select id from source_table", change.getSelectQuery());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
        assertEquals("view remarks", change.getRemarks());
        assertEquals(Boolean.FALSE, change.getFullDefinition());
        assertNull(change.getReplaceIfExists());
        // core MissingViewChangeGenerator does not populate these fields
        assertNull(change.getPath());
        assertNull(change.getRelativeToChangelogFile());
        assertNull(change.getEncoding());
        assertEquals("", change.getTblProperties(), "no tblProperties attribute yields an empty string");
    }

    @Test
    void missingViewWithoutDefinitionUsesCoreFallbackQuery() {
        View view = view(null);

        Change[] changes = fix(view, control);

        assertEquals(1, changes.length);
        CreateViewChangeDatabricks change = (CreateViewChangeDatabricks) changes[0];
        assertEquals("COULD NOT DETERMINE VIEW QUERY", change.getSelectQuery());
        assertEquals(Boolean.FALSE, change.getFullDefinition());
    }

    @Test
    void fullDefinitionFlagIsCopiedFromView() {
        View view = view("select 1");
        view.setContainsFullDefinition(true);

        CreateViewChangeDatabricks change = (CreateViewChangeDatabricks) fix(view, control)[0];

        assertEquals(Boolean.TRUE, change.getFullDefinition());
    }

    @Test
    void tblPropertiesAreFilteredByDeltaAllowList() {
        View view = view("select 1");
        view.setAttribute("tblProperties",
                "'owner'='team-a',delta.internalFlag=true,'delta.columnMapping.mode'='name','retention'='7 days'");

        CreateViewChangeDatabricks change = (CreateViewChangeDatabricks) fix(view, control)[0];

        Set<String> actualProperties = new TreeSet<>(Arrays.asList(change.getTblProperties().split(",")));
        assertEquals(new TreeSet<>(Arrays.asList(
                "'owner'='team-a'",
                "'delta.columnMapping.mode'='name'",
                "'retention'='7 days'")), actualProperties);
    }

    @Test
    void fullyFilteredTblPropertiesBecomeEmptyString() {
        View view = view("select 1");
        view.setAttribute("tblProperties", "delta.internalFlag=true,delta.columnMapping.maxColumnId=5");

        CreateViewChangeDatabricks change = (CreateViewChangeDatabricks) fix(view, control)[0];

        assertEquals("", change.getTblProperties());
    }

    @Test
    void catalogAndSchemaAreOmittedWhenControlFlagsAreFalse() {
        View view = view("select 1");

        CreateViewChangeDatabricks change = (CreateViewChangeDatabricks)
                fix(view, new DiffOutputControl(false, false, false, null))[0];

        assertNull(change.getCatalogName());
        assertNull(change.getSchemaName());
    }

    @Test
    void catalogOnlyAndSchemaOnlyControlsAreRespected() {
        View view = view("select 1");

        CreateViewChangeDatabricks catalogChange = (CreateViewChangeDatabricks)
                fix(view, new DiffOutputControl(true, false, false, null))[0];
        assertEquals("cat", catalogChange.getCatalogName());
        assertNull(catalogChange.getSchemaName());

        CreateViewChangeDatabricks schemaChange = (CreateViewChangeDatabricks)
                fix(view, new DiffOutputControl(false, true, false, null))[0];
        assertNull(schemaChange.getCatalogName());
        assertEquals("sch", schemaChange.getSchemaName());
    }

    @Test
    void columnRemarksChangesFromSuperArePreservedAndAppendedAfterViewChange() {
        View view = view("select id from source_table");
        Column column = new Column("id");
        column.setType(new DataType("INT"));
        column.setRelation(view);
        column.setRemarks("column remarks");
        view.addColumn(column);

        Change[] changes = fix(view, control);

        assertNotNull(changes);
        assertEquals(2, changes.length);
        assertTrue(changes[0] instanceof CreateViewChangeDatabricks);
        assertTrue(changes[1] instanceof SetColumnRemarksChange);
        SetColumnRemarksChange remarksChange = (SetColumnRemarksChange) changes[1];
        assertEquals("id", remarksChange.getColumnName());
        assertEquals("INT", remarksChange.getColumnDataType());
        assertEquals("column remarks", remarksChange.getRemarks());
        assertEquals("v", remarksChange.getTableName());
        assertEquals("cat", remarksChange.getCatalogName());
        assertEquals("sch", remarksChange.getSchemaName());
        assertEquals("VIEW", remarksChange.getColumnParentType());
    }

    // ---------------------------------------------------------------- private copy helper

    @Test
    void privateCreateViewChangeCopierPreservesEveryField() throws Exception {
        CreateViewChange temp = new CreateViewChange();
        temp.setViewName("copied-view");
        temp.setSelectQuery("select 42");
        temp.setReplaceIfExists(true);
        temp.setSchemaName("copied-schema");
        temp.setCatalogName("copied-catalog");
        temp.setRemarks("copied remarks");
        temp.setFullDefinition(true);
        temp.setPath("views/copied.sql");
        temp.setRelativeToChangelogFile(true);
        temp.setEncoding("UTF-8");

        Method method = MissingViewChangeGeneratorDatabricks.class.getDeclaredMethod(
                "getCreateViewChangeDatabricks", String.class, Change[].class);
        method.setAccessible(true);
        CreateViewChangeDatabricks result = (CreateViewChangeDatabricks) method.invoke(
                new MissingViewChangeGeneratorDatabricks(), "'owner'='team-a'", new Change[]{temp});

        assertEquals("copied-view", result.getViewName());
        assertEquals("select 42", result.getSelectQuery());
        assertEquals(Boolean.TRUE, result.getReplaceIfExists());
        assertEquals("copied-schema", result.getSchemaName());
        assertEquals("copied-catalog", result.getCatalogName());
        assertEquals("copied remarks", result.getRemarks());
        assertEquals(Boolean.TRUE, result.getFullDefinition());
        assertEquals("views/copied.sql", result.getPath());
        assertEquals(Boolean.TRUE, result.getRelativeToChangelogFile());
        assertEquals("UTF-8", result.getEncoding());
        assertEquals("'owner'='team-a'", result.getTblProperties());
    }

    @Test
    void createViewChangeFactoryReturnsDatabricksSubclass() {
        CreateViewChange change = new ExposingGenerator().createViewChange();

        assertNotNull(change);
        assertTrue(change instanceof CreateViewChangeDatabricks);
    }

    private static final class ExposingGenerator extends MissingViewChangeGeneratorDatabricks {
        public CreateViewChange createViewChange() {
            return super.createViewChange();
        }
    }
}
