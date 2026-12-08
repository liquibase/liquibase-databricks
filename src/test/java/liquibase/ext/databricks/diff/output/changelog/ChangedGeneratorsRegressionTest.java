package liquibase.ext.databricks.diff.output.changelog;

import java.util.Arrays;

import liquibase.change.Change;
import liquibase.change.core.SetTableRemarksChange;
import liquibase.database.Database;
import liquibase.diff.ObjectDifferences;
import liquibase.diff.compare.CompareControl;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.ext.databricks.change.alterViewProperties.AlterViewPropertiesChangeDatabricks;
import liquibase.ext.databricks.change.createView.CreateViewChangeDatabricks;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.Mockito.mock;

/**
 * Regression tests for the typed-array concatenation in the changed-object generators and for the
 * missing {@code createViewChange()} override.
 */
class ChangedGeneratorsRegressionTest {

    private final DatabricksDatabase databricks = new DatabricksDatabase();
    private final ChangeGeneratorChain chain = mock(ChangeGeneratorChain.class);

    @Test
    void viewTblPropertiesAndRemainingChangesCanBeConcatenated() {
        View view = new View("cat", "sch", "v");
        view.setDefinition("select 1");
        view.setRemarks("new remarks");
        ObjectDifferences differences = new ObjectDifferences(new CompareControl());
        differences.addDifference("tblProperties", "'owner'='team-a'", "");
        differences.addDifference("remarks", "old remarks", "new remarks");

        Change[] changes = new ChangedViewChangeGeneratorDatabricks()
                .fixChanged(view, differences, new DiffOutputControl(), databricks, databricks, chain);

        assertNotNull(changes);
        assertTrue(Arrays.stream(changes).anyMatch(AlterViewPropertiesChangeDatabricks.class::isInstance));
        assertTrue(Arrays.stream(changes).anyMatch(SetTableRemarksChange.class::isInstance));
    }

    @Test
    void viewGeneratorUsesDatabricksCreateViewChange() {
        View view = new View("cat", "sch", "v");
        view.setDefinition("select 1");
        ObjectDifferences differences = new ObjectDifferences(new CompareControl());
        differences.addDifference("definition", "select 1", "select 2");

        Change[] changes = new ChangedViewChangeGeneratorDatabricks()
                .fixChanged(view, differences, new DiffOutputControl(), databricks, databricks, chain);

        assertNotNull(changes);
        assertEquals(1, changes.length);
        assertInstanceOf(CreateViewChangeDatabricks.class, changes[0]);
    }

    @Test
    void tableTblPropertiesAndClusteringChangesCanBeConcatenated() {
        Table table = new Table("cat", "sch", "my_table");
        ObjectDifferences differences = new ObjectDifferences(new CompareControl());
        differences.addDifference("tblProperties", "'owner'='team-a'", "");
        differences.addDifference("clusteringColumns", "a", "b");

        Change[] changes = new ChangedTableChangeGeneratorDatabricks()
                .fixChanged(table, differences, new DiffOutputControl(), databricks, databricks, chain);

        assertNotNull(changes);
        assertEquals(2, changes.length);
    }
}
