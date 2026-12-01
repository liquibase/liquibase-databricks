package liquibase.ext.databricks.snapshot.jvm;

import liquibase.Scope;
import liquibase.database.Database;
import liquibase.executor.Executor;
import liquibase.executor.ExecutorService;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.DatabaseSnapshot;
import liquibase.snapshot.JdbcDatabaseSnapshot;
import liquibase.snapshot.SnapshotGenerator;
import liquibase.snapshot.jvm.ViewSnapshotGenerator;
import liquibase.statement.SqlStatement;
import liquibase.structure.core.Schema;
import liquibase.structure.core.View;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/**
 * Branch tests for {@link ViewSnapshotGeneratorDatabricks#snapshotObject} and its
 * private definition / tblProperties helpers.
 */
class ViewSnapshotGeneratorTest {

    private DatabricksDatabase database;
    private JdbcDatabaseSnapshot snapshot;
    private Executor executor;
    private ViewSnapshotGeneratorDatabricks generator;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        snapshot = mock(JdbcDatabaseSnapshot.class);
        executor = mock(Executor.class);
        generator = new ViewSnapshotGeneratorDatabricks();
        when(snapshot.getDatabase()).thenReturn(database);
        Scope.getCurrentScope().getSingleton(ExecutorService.class).setExecutor("jdbc", database, executor);
    }

    @AfterEach
    void tearDown() {
        Scope.getCurrentScope().getSingleton(ExecutorService.class).reset();
    }

    private static View exampleView(String catalog, String schema, String name) {
        View view = new View();
        view.setName(name);
        view.setSchema(new Schema(catalog, schema));
        return view;
    }

    private static Map<String, Object> definitionRow(String definition) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("VIEW_DEFINITION", definition);
        return row;
    }

    private static Map<String, Object> tblPropertyRow(String key, String value) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("KEY", key);
        row.put("VALUE", value);
        return row;
    }

    @Test
    void snapshotObjectReturnsExampleAsIsWhenDefinitionAlreadySet() throws Exception {
        View view = exampleView("main", "myschema", "v");
        view.setDefinition("SELECT 1");

        assertSame(view, generator.snapshotObject(view, snapshot));
        verifyNoInteractions(executor);
    }

    @Test
    void snapshotObjectReturnsNullWhenMetadataIsEmpty() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(Collections.emptyList());

        assertNull(generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot));
    }

    @Test
    void snapshotObjectReadsDefinitionAndFormatsTblProperties() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(
                Collections.singletonList(definitionRow("SELECT * FROM t")),
                List.of(tblPropertyRow("delta.one", "1"), tblPropertyRow("alpha", "2")));

        View result = (View) generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot);

        assertNotNull(result);
        assertEquals("v", result.getName());
        assertEquals("SELECT * FROM t", result.getDefinition());
        assertEquals("'delta.one'='1', 'alpha'='2'",
                result.getAttribute("tblProperties", String.class));
        assertNotNull(result.getSchema());
    }

    @Test
    void snapshotObjectRemovesTrailingNulCharacterFromDefinition() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(
                Collections.singletonList(definitionRow("SELECT 1\u0000")),
                Collections.emptyList());

        View result = (View) generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot);

        assertEquals("SELECT 1", result.getDefinition());
    }

    @Test
    void snapshotObjectReplacesBlankDefinitionWithPlaceholder() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(
                Collections.singletonList(definitionRow("   \n  ")),
                Collections.emptyList());

        View result = (View) generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot);

        assertEquals("[CANNOT READ VIEW DEFINITION]", result.getDefinition());
    }

    @Test
    void snapshotObjectReplacesEmptyDefinitionWithPlaceholder() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(
                Collections.singletonList(definitionRow("")),
                Collections.emptyList());

        View result = (View) generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot);

        assertEquals("[CANNOT READ VIEW DEFINITION]", result.getDefinition());
    }

    @Test
    void snapshotObjectEmptyTblPropertiesProducesEmptyString() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(
                Collections.singletonList(definitionRow("SELECT 1")),
                Collections.emptyList());

        View result = (View) generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot);

        assertEquals("", result.getAttribute("tblProperties", String.class));
    }

    @Test
    void snapshotObjectNullDefinitionUsesPlaceholder() throws Exception {
        when(executor.queryForList(any(SqlStatement.class))).thenReturn(
                Collections.singletonList(definitionRow(null)), Collections.emptyList());

        View result = (View) generator.snapshotObject(exampleView("main", "myschema", "v"), snapshot);

        assertEquals("[CANNOT READ VIEW DEFINITION]", result.getDefinition());
    }

    @Test
    void priorityIsNoneForNonDatabricksDatabase() {
        assertEquals(SnapshotGenerator.PRIORITY_NONE,
                generator.getPriority(View.class, mock(Database.class)));
    }

    @Test
    void priorityIsRaisedForDatabricksDatabase() {
        assertTrue(generator.getPriority(View.class, database) > SnapshotGenerator.PRIORITY_NONE);
    }

    @Test
    void replacesCoreViewSnapshotGenerator() {
        assertArrayEquals(new Class<?>[]{ViewSnapshotGenerator.class}, generator.replaces());
    }
}
