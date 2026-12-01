package liquibase.ext.databricks.snapshot.jvm;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.CachedRow;
import liquibase.snapshot.JdbcDatabaseSnapshot;
import liquibase.snapshot.SnapshotControl;
import liquibase.structure.core.ForeignKey;
import liquibase.structure.core.Table;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Regression test: {@code addTo} must persist the discovered foreign keys on the table
 * instead of adding them to the transient list returned by {@code Table#getOutgoingForeignKeys()}.
 */
class ForeignKeySnapshotRetentionRegressionTest {

    @Test
    void addToPersistsForeignKeysOnAPlainTable() throws Exception {
        DatabricksDatabase database = new DatabricksDatabase();
        JdbcDatabaseSnapshot snapshot = mock(JdbcDatabaseSnapshot.class);
        SnapshotControl control = mock(SnapshotControl.class);
        when(control.shouldInclude(ForeignKey.class)).thenReturn(true);
        when(snapshot.getSnapshotControl()).thenReturn(control);
        when(snapshot.getDatabase()).thenReturn(database);

        JdbcDatabaseSnapshot.CachingDatabaseMetaData metaData =
                mock(JdbcDatabaseSnapshot.CachingDatabaseMetaData.class);
        when(snapshot.getMetaDataFromCache()).thenReturn(metaData);
        when(metaData.getForeignKeys(nullable(String.class), nullable(String.class), nullable(String.class), nullable(String.class)))
                .thenReturn(List.of(new CachedRow(Map.of("FK_NAME", "fk_child_parent"))));

        Table table = new Table("main", "sch", "child");
        new ForeignKeySnapshotGeneratorDatabricks().addTo(table, snapshot);

        assertEquals(1, table.getOutgoingForeignKeys().size());
        assertEquals("fk_child_parent", table.getOutgoingForeignKeys().get(0).getName());
    }
}
