package liquibase.ext.databricks.diff.output.changelog;

import java.util.Arrays;

import liquibase.change.Change;
import liquibase.change.core.SetTableRemarksChange;
import liquibase.database.Database;
import liquibase.diff.Difference;
import liquibase.diff.ObjectDifferences;
import liquibase.diff.compare.CompareControl;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGenerator;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.ext.databricks.change.alterCluster.AlterClusterChangeDatabricks;
import liquibase.ext.databricks.change.alterCluster.ColumnConfig;
import liquibase.ext.databricks.change.alterTableProperties.AlterTablePropertiesChangeDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.structure.core.Column;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

/**
 * Tests for {@link ChangedTableChangeGeneratorDatabricks}.
 */
class ChangedTableChangeGeneratorDatabricksTest {

    private final DatabricksDatabase databricks = new DatabricksDatabase();
    private final ChangeGeneratorChain chain = mock(ChangeGeneratorChain.class);
    private final DiffOutputControl control = new DiffOutputControl();
    private final Table table = new Table("cat", "sch", "tbl");

    private static ObjectDifferences differences() {
        return new ObjectDifferences(new CompareControl());
    }

    private Change[] fix(ObjectDifferences differences, DiffOutputControl diffControl) {
        return new ChangedTableChangeGeneratorDatabricks()
                .fixChanged(table, differences, diffControl, databricks, databricks, chain);
    }

    private static Set<Class<?>> changeTypes(Change[] changes) {
        Set<Class<?>> types = new HashSet<>();
        for (Change change : changes) {
            types.add(change.getClass());
        }
        return types;
    }

    // ---------------------------------------------------------------- getPriority

    @Test
    void databricksTableUsesDatabasePriority() {
        assertEquals(ChangeGenerator.PRIORITY_DATABASE,
                new ChangedTableChangeGeneratorDatabricks().getPriority(Table.class, databricks));
    }

    @Test
    void unsupportedTypeOrDatabaseReturnsNone() {
        ChangedTableChangeGeneratorDatabricks generator = new ChangedTableChangeGeneratorDatabricks();
        Database otherDatabase = mock(Database.class);

        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(View.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Column.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE, generator.getPriority(Table.class, otherDatabase));
    }

    // ---------------------------------------------------------------- no relevant differences

    @Test
    void noDifferencesAtAllReturnsNull() {
        assertNull(fix(differences(), control));
    }

    @Test
    void unrelatedDifferenceReturnsSuperChangesUnchanged() {
        table.setRemarks("new remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("remarks", "old remarks", "new remarks");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof SetTableRemarksChange);
        SetTableRemarksChange remarkChange = (SetTableRemarksChange) changes[0];
        assertEquals("cat", remarkChange.getCatalogName());
        assertEquals("sch", remarkChange.getSchemaName());
        assertEquals("tbl", remarkChange.getTableName());
        assertEquals("new remarks", remarkChange.getRemarks());
    }

    @Test
    void tablespaceOnlyDifferenceProducesNoChange() {
        ObjectDifferences differences = differences();
        differences.addDifference("tablespace", "old", "new");

        assertNull(fix(differences, control));
    }

    // ---------------------------------------------------------------- tblProperties

    @Test
    void tblPropertiesDifferenceAppendsAlterTablePropertiesChange() {
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof AlterTablePropertiesChangeDatabricks);
        AlterTablePropertiesChangeDatabricks change = (AlterTablePropertiesChangeDatabricks) changes[0];
        assertEquals("tbl", change.getTableName());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
        assertNotNull(change.getSetExtendedTableProperties());
        assertEquals("'owner'='team-a'", change.getSetExtendedTableProperties().getTblProperties());
        assertNull(change.getUnsetExtendedTableProperties());
    }

    @Test
    void removedTblPropertyProducesUnsetChange() {
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "", "'owner'='team-a'");

        Change[] changes = fix(differences, control);

        assertEquals(1, changes.length);
        AlterTablePropertiesChangeDatabricks change = (AlterTablePropertiesChangeDatabricks) changes[0];
        assertNotNull(change.getUnsetExtendedTableProperties());
        assertEquals("'owner'", change.getUnsetExtendedTableProperties().getTblProperties());
        assertNull(change.getSetExtendedTableProperties());
    }

    @Test
    void unchangedTblPropertiesProduceEmptyChangeArray() {
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "'owner'='team-a'");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(0, changes.length);
    }

    // ---------------------------------------------------------------- clusteringColumns

    @Test
    void clusterRemovalWithNullReferenceProducesNoneConfig() {
        ObjectDifferences differences = differences();
        differences.addDifference("clusteringColumns", null, "a,b");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertTrue(changes[0] instanceof AlterClusterChangeDatabricks);
        AlterClusterChangeDatabricks change = (AlterClusterChangeDatabricks) changes[0];
        assertEquals("tbl", change.getTableName());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
        assertNotNull(change.getColumns());
        assertTrue(change.getColumns().isEmpty());
        assertNotNull(change.getClusterBy());
        assertEquals(1, change.getClusterBy().size());
        assertEquals("true", change.getClusterBy().get(0).getNone());
    }

    @Test
    void clusterAdditionWithReferenceListProducesColumnConfigs() {
        ObjectDifferences differences = differences();
        differences.addDifference("clusteringColumns", "a,b", null);

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        AlterClusterChangeDatabricks change = (AlterClusterChangeDatabricks) changes[0];
        assertNotNull(change.getClusterBy());
        assertTrue(change.getClusterBy().isEmpty());
        assertNotNull(change.getColumns());
        assertEquals(2, change.getColumns().size());
        assertEquals("a", change.getColumns().get(0).getName());
        assertEquals("b", change.getColumns().get(1).getName());
        assertEquals("tbl", change.getTableName());
        assertEquals("cat", change.getCatalogName());
        assertEquals("sch", change.getSchemaName());
    }

    @Test
    void clusterDefinitionChangedFromListToOtherListUsesReferenceColumns() {
        ObjectDifferences differences = differences();
        differences.addDifference("clusteringColumns", "a,b", "b,a");

        Change[] changes = fix(differences, control);

        assertEquals(1, changes.length);
        AlterClusterChangeDatabricks change = (AlterClusterChangeDatabricks) changes[0];
        assertEquals(2, change.getColumns().size());
        assertEquals("a", change.getColumns().get(0).getName());
        assertEquals("b", change.getColumns().get(1).getName());
    }

    @Test
    void equalClusteringColumnsProduceEmptyChangeArray() {
        ObjectDifferences sameValues = differences();
        sameValues.addDifference("clusteringColumns", "a,b", "a,b");

        Change[] sameResult = fix(sameValues, control);
        assertNotNull(sameResult);
        assertEquals(0, sameResult.length);

        ObjectDifferences bothNull = differences();
        bothNull.addDifference("clusteringColumns", null, null);
        Change[] nullResult = fix(bothNull, control);
        assertNotNull(nullResult);
        assertEquals(0, nullResult.length);
    }

    @Test
    void clusteringCatalogAndSchemaFollowControlFlags() {
        boolean[][] flagCombinations = {{true, true}, {true, false}, {false, true}, {false, false}};
        for (boolean[] flags : flagCombinations) {
            ObjectDifferences differences = differences();
            differences.addDifference("clusteringColumns", "a", null);
            DiffOutputControl diffControl = new DiffOutputControl(flags[0], flags[1], false, null);

            Change[] changes = fix(differences, diffControl);

            assertEquals(1, changes.length);
            AlterClusterChangeDatabricks change = (AlterClusterChangeDatabricks) changes[0];
            if (flags[0]) {
                assertEquals("cat", change.getCatalogName());
            } else {
                assertNull(change.getCatalogName());
            }
            if (flags[1]) {
                assertEquals("sch", change.getSchemaName());
            } else {
                assertNull(change.getSchemaName());
            }
        }
    }

    @Test
    void clusteringColumnNamesAreSplitOnCommaWithoutTrimming() {
        ObjectDifferences differences = differences();
        differences.addDifference("clusteringColumns", "a, b", null);

        Change[] changes = fix(differences, control);

        assertEquals(1, changes.length);
        assertEquals(2, ((AlterClusterChangeDatabricks) changes[0]).getColumns().size());
        assertEquals("a", ((AlterClusterChangeDatabricks) changes[0]).getColumns().get(0).getName());
        assertEquals(" b", ((AlterClusterChangeDatabricks) changes[0]).getColumns().get(1).getName());
    }

    // ---------------------------------------------------------------- combined and append behaviour

    @Test
    void tblPropertiesAndClusteringDifferencesAreConcatenatedWithoutSuperChanges() {
        ObjectDifferences differences = differences();
        differences.addDifference("tblProperties", "'owner'='team-a'", "");
        differences.addDifference("clusteringColumns", "a,b", null);

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(2, changes.length);
        Set<Class<?>> types = changeTypes(changes);
        assertTrue(types.contains(AlterTablePropertiesChangeDatabricks.class));
        assertTrue(types.contains(AlterClusterChangeDatabricks.class));
    }

    @Test
    void tblPropertiesAndClusteringDifferencesAreBothReturnedWhenSuperChangesExist() {
        // A non-empty super result is a plain Change[] so appending both Databricks changes works.
        table.setRemarks("new remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("remarks", "old remarks", "new remarks");
        differences.addDifference("tblProperties", "'owner'='team-a'", "");
        differences.addDifference("clusteringColumns", "a,b", null);

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(3, changes.length);
        Set<Class<?>> types = changeTypes(changes);
        assertTrue(types.contains(AlterTablePropertiesChangeDatabricks.class));
        assertTrue(types.contains(AlterClusterChangeDatabricks.class));
        assertTrue(types.contains(SetTableRemarksChange.class));

        for (Change change : changes) {
            if (change instanceof AlterTablePropertiesChangeDatabricks) {
                assertEquals("'owner'='team-a'",
                        ((AlterTablePropertiesChangeDatabricks) change).getSetExtendedTableProperties().getTblProperties());
            } else if (change instanceof AlterClusterChangeDatabricks) {
                AlterClusterChangeDatabricks clusterChange = (AlterClusterChangeDatabricks) change;
                assertEquals(2, clusterChange.getColumns().size());
                assertEquals("a", clusterChange.getColumns().get(0).getName());
                assertEquals("b", clusterChange.getColumns().get(1).getName());
            }
        }
    }

    @Test
    void tblPropertiesChangeIsAppendedAfterSuperChanges() {
        table.setRemarks("new remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("remarks", "old remarks", "new remarks");
        differences.addDifference("tblProperties", "'owner'='team-a'", "");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(2, changes.length);
        assertTrue(changes[0] instanceof SetTableRemarksChange);
        assertTrue(changes[1] instanceof AlterTablePropertiesChangeDatabricks);
        assertEquals("new remarks", ((SetTableRemarksChange) changes[0]).getRemarks());
    }

    @Test
    void clusterChangeIsAppendedAfterSuperChanges() {
        table.setRemarks("new remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("remarks", "old remarks", "new remarks");
        differences.addDifference("clusteringColumns", "a", null);

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(2, changes.length);
        assertTrue(changes[0] instanceof SetTableRemarksChange);
        assertTrue(changes[1] instanceof AlterClusterChangeDatabricks);
    }

    @Test
    void allThreeDifferenceKindsProduceSuperChangesPlusBothDatabricksChanges() {
        table.setRemarks("new remarks");
        ObjectDifferences differences = differences();
        differences.addDifference("remarks", "old remarks", "new remarks");
        differences.addDifference("tblProperties", "'owner'='team-a'", "");
        differences.addDifference("clusteringColumns", null, "a");

        Change[] changes = fix(differences, control);

        assertNotNull(changes);
        assertEquals(3, changes.length);
        assertTrue(changes[0] instanceof SetTableRemarksChange);
        Set<Class<?>> appended = changes[1] == null ? new HashSet<>() : Arrays.stream(changes)
                .skip(1).map(Change::getClass).collect(Collectors.toSet());
        assertTrue(appended.contains(AlterTablePropertiesChangeDatabricks.class));
        assertTrue(appended.contains(AlterClusterChangeDatabricks.class));
    }
}
