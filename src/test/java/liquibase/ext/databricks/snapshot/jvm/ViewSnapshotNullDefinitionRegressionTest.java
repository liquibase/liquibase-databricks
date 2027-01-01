package liquibase.ext.databricks.snapshot.jvm;

import java.util.HashMap;

import liquibase.Scope;
import liquibase.executor.Executor;
import liquibase.executor.ExecutorService;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.DatabaseSnapshot;
import liquibase.structure.DatabaseObject;
import liquibase.structure.core.View;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Regression test for a {@code NULL VIEW_DEFINITION} returned by Databricks.
 */
class ViewSnapshotNullDefinitionRegressionTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    @AfterEach
    void clearExecutor() {
        Scope.getCurrentScope().getSingleton(ExecutorService.class).clearExecutor("jdbc", database);
    }

    @Test
    void nullDefinitionUsesThePlaceholderInsteadOfThrowing() throws Exception {
        Executor executor = mock(Executor.class);
        Scope.getCurrentScope().getSingleton(ExecutorService.class).setExecutor("jdbc", database, executor);
        Map<String, Object> viewRow = new HashMap<>();
        viewRow.put("VIEW_DEFINITION", null);
        when(executor.queryForList(any()))
                .thenReturn(List.of(viewRow))
                .thenReturn(List.of());

        DatabaseSnapshot snapshot = mock(DatabaseSnapshot.class);
        when(snapshot.getDatabase()).thenReturn(database);

        DatabaseObject result = new ViewSnapshotGeneratorDatabricks()
                .snapshotObject(new View("cat", "sch", "my_view"), snapshot);

        assertEquals("[CANNOT READ VIEW DEFINITION]", ((View) result).getDefinition());
    }
}
