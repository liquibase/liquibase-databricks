package liquibase.ext.databricks.diff.output.changelog;

import java.util.stream.Collectors;

import java.util.Arrays;

import liquibase.change.Change;
import liquibase.change.core.CreateViewChange;
import liquibase.change.core.SetTableRemarksChange;
import liquibase.database.Database;
import liquibase.diff.ObjectDifferences;
import liquibase.diff.compare.CompareControl;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGenerator;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.ext.databricks.change.alterViewProperties.AlterViewPropertiesChangeDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.structure.core.Column;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link ChangedViewChangeGeneratorDatabricks}.
 */
class ChangedViewChangeGeneratorDatabricksTest {

    private final DatabricksDatabase databricks = new DatabricksDatabase();
    private final ChangeGeneratorChain chain = mock(ChangeGeneratorChain.class);
    private final DiffOutputControl control = new DiffOutputControl();
    private final View view = new View("cat", "sch", "v");

    private static ObjectDifferences differences() {
        return new ObjectDifferences(new CompareControl());
    }

    private Change[] fix(ObjectDifferences differences, DiffOutputControl diffControl) {
        return new ChangedViewChangeGeneratorDatabricks()
                .fixChanged(view, differences, diffControl, databricks, databricks, chain);
    }

    // ---------------------------------------------------------------- getPriority

    @Test
    void databricksViewUsesDatabasePriority() {
        assertEquals(ChangeGenerator.PRIORITY_DATABASE,
                new ChangedViewChangeGeneratorDatabricks().getPriority(View.class, databricks));
    }

    @Test
    void unsupportedTypeOrDatabaseReturnsNone() {
        ChangedViewChangeGeneratorDatabricks generator = new ChangedViewChangeGeneratorDatabricks();
        Database otherDatabase = mock(Database.class);

        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Table.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Column.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(View.class, otherDatabase));
    }

    // ---------------------------------------------------------------- no differences

    @Test
    void noDifferencesReturnsNull() {
        assertNull(fix(differences(), control));
    }

    @Test
    void onlyTblPropertiesProducesAlterViewChangeWithoutCallingSuperGenerator() {
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof AlterViewPropertiesChangeDatabricks);
        AlterViewPropertiesChangeDatabricks change = (AlterViewPropertiesChangeDatabricks) changes[0];
        assertEquals("v", change.getViewName());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
        assertEquals("'owner'='team-a'", change.getSetExtendedTableProperties().getTblProperties());
        assertNull(change.getUnsetExtendedTableProperties());
        assertFalse(differences.hasDifferences(), "tblProperties difference must be removed");
        assertNull(differences.getDifference("tblProperties"));
    }

    @Test
    void unchangedTblPropertiesProduceEmptyChangeArray() {
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "'owner'='team-a'");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(0, changes.length);
        assertFalse(differences.hasDifferences());
    }

    // ---------------------------------------------------------------- remaining differences call super

    @Test
    void remainingDifferenceIsPassedToSuperGenerator() {
        view.setDefinition("select 1");
        view.setContainsFullDefinition(true);
        ObjectDifferences differences = differences();
        differences.addDifference("definition", "select 1", "select 2");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof liquibase.ext.databricks.change.createView.CreateViewChangeDatabricks);
        CreateViewChange change = (CreateViewChange) changes[0];
        assertEquals("v", change.getViewName());
        assertEquals("select 1", change.getSelectQuery());
        assertEquals(Boolean.TRUE, change.getReplaceIfExists());
        assertEquals(Boolean.TRUE, change.getFullDefinition());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
    }

    @Test
    void remainingRemarksDifferenceAlsoProducesSuperRemarksChange() {
        view.setDefinition("select 1");
        view.setRemarks("new view remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("remarks", "old remarks", "new remarks");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(2, changes.length);
        assertTrue(changes[0] instanceof liquibase.ext.databricks.change.createView.CreateViewChangeDatabricks);
        assertTrue(changes[1] instanceof SetTableRemarksChange);
        SetTableRemarksChange remarksChange = (SetTableRemarksChange) changes[1];
        assertEquals("cat", remarksChange.getCatalogName());
        assertEquals("sch", remarksChange.getSchemaName());
        assertEquals("v", remarksChange.getTableName());
        assertEquals("new view remarks", remarksChange.getRemarks());
    }

    @Test
    void missingViewDefinitionUsesCoreFallbackQuery() {
        ObjectDifferences differences = differences();
        differences.addDifference("definition", null, "select 2");

        CreateViewChange change = (CreateViewChange) fix(differences, control)[0];

        assertEquals("COULD NOT DETERMINE VIEW QUERY", change.getSelectQuery());
        assertEquals(Boolean.FALSE, change.getFullDefinition());
    }

    // ---------------------------------------------------------------- tblProperties + super changes

    @Test
    void tblPropertiesCombinedWithRemainingDifferenceAreConcatenated() {
        view.setDefinition("select 1");
        view.setRemarks("new view remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "");
        differences.addDifference("remarks", "old remarks", "new remarks");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(3, changes.length);
        Set<Class<?>> types = Arrays.stream(changes)
                .map(Change::getClass).collect(Collectors.toSet());
        assertTrue(types.contains(AlterViewPropertiesChangeDatabricks.class));
        assertTrue(types.contains(liquibase.ext.databricks.change.createView.CreateViewChangeDatabricks.class));
        assertTrue(types.contains(SetTableRemarksChange.class));
    }

    @Test
    void emptyTblPropertiesChangeCombinedWithRemainingDifferenceIsHandled() {
        view.setDefinition("select 1");
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "'owner'='team-a'");
        differences.addDifference("definition", "select 1", "select 2");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof liquibase.ext.databricks.change.createView.CreateViewChangeDatabricks);
    }

    // ---------------------------------------------------------------- catalog / schema flags

    @Test
    void catalogAndSchemaAreOmittedWhenControlFlagsAreFalse() {
        DiffOutputControl noNames = new DiffOutputControl(false, false, false, null);
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "");

        Change[] changes = fix(differences, noNames);

        assertEquals(1, changes.length);
        AlterViewPropertiesChangeDatabricks alterChange = (AlterViewPropertiesChangeDatabricks) changes[0];
        assertNull(alterChange.getCatalogName());
        assertNull(alterChange.getSchemaName());
    }

    @Test
    void catalogOnlyAndSchemaOnlyControlsAreRespected() {
        view.setDefinition("select 1");

        ObjectDifferences catalogDifferences = differences();
        catalogDifferences.addDifference("tblProperties", "'owner'='team-a'", "");
        Change[] catalogChanges = fix(catalogDifferences, new DiffOutputControl(true, false, false, null));
        assertEquals("cat", ((AlterViewPropertiesChangeDatabricks) catalogChanges[0]).getCatalogName());
        assertNull(((AlterViewPropertiesChangeDatabricks) catalogChanges[0]).getSchemaName());

        ObjectDifferences schemaDifferences = differences();
        schemaDifferences.addDifference("tblProperties", "'owner'='team-a'", "");
        Change[] schemaChanges = fix(schemaDifferences, new DiffOutputControl(false, true, false, null));
        assertNull(((AlterViewPropertiesChangeDatabricks) schemaChanges[0]).getCatalogName());
        assertEquals("sch", ((AlterViewPropertiesChangeDatabricks) schemaChanges[0]).getSchemaName());
    }

    @Test
    void filteredDeltaPropertiesAreOmittedFromAlterViewChange() {
        view.setAttribute("tblProperties", "'owner'='team-a',delta.internalFlag=true");
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties",
                "'owner'='team-a',delta.internalFlag=true", "");

        AlterViewPropertiesChangeDatabricks change =
                (AlterViewPropertiesChangeDatabricks) fix(differences, control)[0];

        assertEquals("'owner'='team-a'", change.getSetExtendedTableProperties().getTblProperties());
    }
}
