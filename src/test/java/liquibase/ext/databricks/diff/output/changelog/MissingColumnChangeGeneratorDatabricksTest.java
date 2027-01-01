package liquibase.ext.databricks.diff.output.changelog;

import liquibase.change.AddColumnConfig;
import liquibase.change.Change;
import liquibase.change.ConstraintsConfig;
import liquibase.change.core.AddColumnChange;
import liquibase.change.core.AddDefaultValueChange;
import liquibase.change.core.AddNotNullConstraintChange;
import liquibase.change.core.CreateTableChange;
import liquibase.database.Database;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGenerator;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.DatabaseFunction;
import liquibase.structure.DatabaseObject;
import liquibase.structure.core.Column;
import liquibase.structure.core.DataType;
import liquibase.structure.core.Schema;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doCallRealMethod;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

/**
 * Branch-focused tests for
 * {@link MissingColumnChangeGeneratorDatabricks}.
 *
 * <p>The interesting behaviour of this generator lives in private helpers that are
 * only reachable after {@code super.fixMissing(...)} has produced an
 * {@link AddColumnChange}. The public flow is exercised with a real
 * {@link DatabricksDatabase} and snapshotted structures, while the private helpers
 * are additionally driven directly through reflection so every condition can be
 * controlled deterministically (no database connection is ever opened).</p>
 */
class MissingColumnChangeGeneratorDatabricksTest {

    private final MissingColumnChangeGeneratorDatabricks generator =
            new MissingColumnChangeGeneratorDatabricks();
    private final DatabricksDatabase databricks = new DatabricksDatabase();
    private final ChangeGeneratorChain chain = mock(ChangeGeneratorChain.class);

    // ------------------------------------------------------------------ builders

    /** Default control (catalog and schema included). */
    private static DiffOutputControl allNames() {
        return new DiffOutputControl();
    }

    /** Control that omits catalog and schema names. */
    private static DiffOutputControl noNames() {
        return new DiffOutputControl(false, false, false, null);
    }

    private static DiffOutputControl catalogOnly() {
        return new DiffOutputControl(true, false, false, null);
    }

    private static DiffOutputControl schemaOnly() {
        return new DiffOutputControl(false, true, false, null);
    }

    private Column column(String name, String typeName) {
        Column column = new Column(name);
        column.setRelation(new Table("cat", "sch", "tbl"));
        column.setType(new DataType(typeName));
        return column;
    }

    private Column columnOnSnapshottedTable(String name, String typeName) {
        Column column = column(name, typeName);
        Table table = new Table("cat", "sch", "tbl");
        table.setSnapshotId("snapshot-1");
        column.setRelation(table);
        return column;
    }

    private Column columnOnTable(String name) {
        Column column = new Column(name);
        column.setRelation(new Table("cat", "sch", "tbl"));
        return column;
    }

    private AddColumnConfig config(String name, String type) {
        AddColumnConfig config = new AddColumnConfig();
        config.setName(name);
        config.setType(type);
        return config;
    }

    private AddColumnChange change(AddColumnConfig config) {
        AddColumnChange change = new AddColumnChange();
        change.setCatalogName("cat");
        change.setSchemaName("sch");
        change.setTableName("tbl");
        change.addColumn(config);
        return change;
    }

    private AddColumnChange change(String columnName) {
        return change(config(columnName, "INT"));
    }

    private AddColumnChange currentChange(String name, String tableName,
                                          String catalogName, String schemaName) {
        AddColumnChange change = new AddColumnChange();
        change.setTableName(tableName);
        change.setCatalogName(catalogName);
        change.setSchemaName(schemaName);
        change.addColumn(config(name, "INT"));
        return change;
    }

    // ---------------------------------------------------------------- reflection

    private static Method method(String name, Class<?>... parameterTypes) {
        try {
            Method method = MissingColumnChangeGeneratorDatabricks.class
                    .getDeclaredMethod(name, parameterTypes);
            method.setAccessible(true);
            return method;
        } catch (NoSuchMethodException e) {
            throw new AssertionError("Missing method " + name, e);
        }
    }

    private Change[] handleMissing(Column column, DiffOutputControl control, Change[] changes)
            throws Exception {
        return (Change[]) method("handleMissingColumnConstraints", Column.class,
                DiffOutputControl.class, Change[].class)
                .invoke(generator, column, control, changes);
    }

    private Change[] split(Column column, DiffOutputControl control, AddColumnChange change)
            throws Exception {
        return (Change[]) method("splitAddColumnChange", Column.class, DiffOutputControl.class,
                Change[].class, AddColumnChange.class)
                .invoke(generator, column, control, new Change[]{change}, change);
    }

    private AddDefaultValueChange handleDefaultValue(Column column, DiffOutputControl control,
                                                     AddColumnChange change) throws Exception {
        return (AddDefaultValueChange) method("handleDefaultValue", Column.class,
                DiffOutputControl.class, AddColumnChange.class)
                .invoke(generator, column, control, change);
    }

    private AddNotNullConstraintChange handleNotNull(Column column, DiffOutputControl control,
                                                     AddColumnChange change) throws Exception {
        return (AddNotNullConstraintChange) method("handleNotNull", Column.class,
                DiffOutputControl.class, AddColumnChange.class)
                .invoke(generator, column, control, change);
    }

    private AddNotNullConstraintChange createAddNotNullConstraintChange(AddColumnConfig config,
                                                                       ConstraintsConfig constraints,
                                                                       String notNullConstraintName)
            throws Exception {
        return (AddNotNullConstraintChange) method("createAddNotNullConstraintChange",
                AddColumnConfig.class, ConstraintsConfig.class, String.class)
                .invoke(generator, config, constraints, notNullConstraintName);
    }

    private boolean isCurrentColumnChange(Change change, Column column, DiffOutputControl control)
            throws Exception {
        return (Boolean) method("isCurrentColumnChange", Change.class, Column.class,
                DiffOutputControl.class).invoke(generator, change, column, control);
    }

    // ---------------------------------------------------------------- getPriority

    @Test
    void getPriorityDatabricksColumnReturnsDatabasePriority() {
        assertEquals(ChangeGenerator.PRIORITY_DATABASE,
                generator.getPriority(Column.class, databricks));
    }

    @Test
    void getPriorityDatabricksUnsupportedObjectTypeReturnsNone() {
        assertEquals(ChangeGenerator.PRIORITY_NONE,
                generator.getPriority(Table.class, databricks));
        assertEquals(ChangeGenerator.PRIORITY_NONE,
                generator.getPriority(View.class, databricks));
    }

    @Test
    void getPriorityNonDatabricksDatabaseReturnsNone() {
        Database other = mock(Database.class);
        assertEquals(ChangeGenerator.PRIORITY_NONE,
                generator.getPriority(Column.class, other));
    }

    // ---------------------------------------------------------------- fixMissing (public)

    @Test
    void fixMissingReturnsNullForColumnOnView() {
        View view = new View("cat", "sch", "v");
        view.setSnapshotId("snapshot-v");
        Column column = new Column("c");
        column.setRelation(view);
        column.setType(new DataType("STRING"));

        assertNull(generator.fixMissing(column, allNames(), databricks, databricks, chain));
    }

    @Test
    void fixMissingReturnsNullWhenRelationHasNoSnapshotId() {
        Column column = column("c", "INT");
        assertNull(generator.fixMissing(column, allNames(), databricks, databricks, chain));
    }

    @Test
    void fixMissingSplitsLiteralDefaultAndNotNullThroughSpy() {
        Column column = columnOnSnapshottedTable("amount", "INT");
        column.setNullable(false);
        column.setDefaultValue("42");
        column.setDefaultValueConstraintName("df_amount");
        column.setValidateNullable(false);
        column.setAttribute("notNullConstraintName", "nn_amount");

        MissingColumnChangeGeneratorDatabricks testDouble =
                spy(new MissingColumnChangeGeneratorDatabricks());
        doCallRealMethod().when(testDouble).fixMissing(any(DatabaseObject.class),
                any(DiffOutputControl.class), any(Database.class), any(Database.class),
                any(ChangeGeneratorChain.class));

        Change[] changes = testDouble.fixMissing(column, allNames(), databricks, databricks, chain);

        assertEquals(3, changes.length);
        AddColumnChange addColumn = (AddColumnChange) changes[0];
        assertEquals("tbl", addColumn.getTableName());
        assertEquals("cat", addColumn.getCatalogName());
        assertEquals("sch", addColumn.getSchemaName());
        AddColumnConfig config = addColumn.getColumns().get(0);
        assertEquals("amount", config.getName());
        assertEquals("INT", config.getType());
        assertNull(config.getDefaultValue());
        assertNull(config.getDefaultValueComputed());
        assertNull(config.getComputed());
        assertNull(config.getConstraints(), "empty constraints must be removed");

        AddDefaultValueChange defaultValue = (AddDefaultValueChange) changes[1];
        assertEquals("cat", defaultValue.getCatalogName());
        assertEquals("sch", defaultValue.getSchemaName());
        assertEquals("tbl", defaultValue.getTableName());
        assertEquals("amount", defaultValue.getColumnName());
        assertEquals("INT", defaultValue.getColumnDataType());
        assertEquals("42", defaultValue.getDefaultValue());
        assertNull(defaultValue.getDefaultValueComputed());
        assertEquals("df_amount", defaultValue.getDefaultValueConstraintName());

        AddNotNullConstraintChange notNull = (AddNotNullConstraintChange) changes[2];
        assertEquals("cat", notNull.getCatalogName());
        assertEquals("sch", notNull.getSchemaName());
        assertEquals("tbl", notNull.getTableName());
        assertEquals("amount", notNull.getColumnName());
        assertEquals("INT", notNull.getColumnDataType());
        assertEquals(Boolean.FALSE, notNull.getValidate());
        assertEquals("nn_amount", notNull.getConstraintName());
    }

    @Test
    void fixMissingCreatesNotNullChangeWithoutDefault() {
        Column column = columnOnSnapshottedTable("c", "INT");
        column.setNullable(false);
        column.setValidateNullable(false);

        Change[] changes = generator.fixMissing(column, allNames(), databricks, databricks, chain);

        assertEquals(2, changes.length);
        AddColumnConfig config = ((AddColumnChange) changes[0]).getColumns().get(0);
        assertNull(config.getConstraints(), "cleared constraint fields make the config empty");
        AddNotNullConstraintChange notNull = (AddNotNullConstraintChange) changes[1];
        assertEquals("c", notNull.getColumnName());
        assertEquals("INT", notNull.getColumnDataType());
        assertEquals("tbl", notNull.getTableName());
        assertEquals("cat", notNull.getCatalogName());
        assertEquals("sch", notNull.getSchemaName());
        assertEquals(Boolean.FALSE, notNull.getValidate());
        assertNull(notNull.getConstraintName());
    }

    @Test
    void fixMissingSplitsComputedDefaultThroughRealSuper() {
        Column column = columnOnSnapshottedTable("created_at", "TIMESTAMP");
        DatabaseFunction computed = new DatabaseFunction("current_timestamp()");
        column.setDefaultValue(computed);

        Change[] changes = generator.fixMissing(column, allNames(), databricks, databricks, chain);

        assertEquals(2, changes.length);
        AddColumnConfig config = ((AddColumnChange) changes[0]).getColumns().get(0);
        assertNull(config.getDefaultValue());
        assertNull(config.getDefaultValueComputed());
        AddDefaultValueChange defaultValue = (AddDefaultValueChange) changes[1];
        assertSame(computed, defaultValue.getDefaultValueComputed());
        assertNull(defaultValue.getDefaultValue());
        assertEquals("TIMESTAMP", defaultValue.getColumnDataType());
    }

    @Test
    void fixMissingLeavesNonMatchingAddColumnChangeUntouched() {
        AddColumnConfig preset = new AddColumnConfig() {
            @Override
            public String getName() {
                return "different-name";
            }
        };
        preset.setDefaultValue("kept");
        Column column = columnOnSnapshottedTable("c", "STRING");

        Change[] changes = new PresetConfigGenerator(preset)
                .fixMissing(column, allNames(), databricks, databricks, chain);

        assertEquals(1, changes.length);
        assertSame(preset, ((AddColumnChange) changes[0]).getColumns().get(0));
        assertEquals("kept", preset.getDefaultValue());
    }

    // ---------------------------------------------------------------- handleMissingColumnConstraints

    @Test
    void handleMissingReturnsSameArrayForEmptyChanges() throws Exception {
        Column column = column("c", "INT");
        Change[] input = new Change[0];

        assertSame(input, handleMissing(column, allNames(), input));
    }

    @Test
    void handleMissingReturnsSameArrayWhenNoAddColumnChangeIsPresent() throws Exception {
        Column column = column("c", "INT");
        Change[] input = new Change[]{new CreateTableChange()};

        Change[] result = handleMissing(column, allNames(), input);

        assertSame(input, result);
        assertSame(input[0], result[0]);
    }

    @Test
    void handleMissingReturnsSameArrayWhenAddColumnChangeDoesNotMatch() throws Exception {
        Column column = column("c", "INT");
        AddColumnChange other = change(config("other", "INT"));
        Change[] input = new Change[]{other};

        Change[] result = handleMissing(column, allNames(), input);

        assertSame(input, result);
        assertNull(other.getColumns().get(0).getDefaultValue());
    }

    @Test
    void handleMissingSplitsMatchingAddColumnChange() throws Exception {
        Column column = column("amount", "INT");
        AddColumnConfig config = config("amount", "INT");
        config.setDefaultValue("42");
        AddColumnChange change = change(config);
        Change[] input = new Change[]{change};

        Change[] result = handleMissing(column, allNames(), input);

        assertEquals(2, result.length);
        assertSame(change, result[0]);
        assertTrue(result[1] instanceof AddDefaultValueChange);
        assertNull(config.getDefaultValue());
    }

    // ---------------------------------------------------------------- splitAddColumnChange

    @Test
    void splitAddsDefaultValueChangeForLiteralDefault() throws Exception {
        Column column = column("amount", "INT");
        column.setDefaultValueConstraintName("df_amount");
        AddColumnConfig config = config("amount", "INT");
        config.setDefaultValue("42");
        config.setComputed(true);

        Change[] result = split(column, allNames(), change(config));

        assertEquals(2, result.length);
        assertNull(config.getDefaultValue());
        assertNull(config.getDefaultValueComputed());
        assertNull(config.getComputed());
        AddDefaultValueChange defaultValue = (AddDefaultValueChange) result[1];
        assertEquals("cat", defaultValue.getCatalogName());
        assertEquals("sch", defaultValue.getSchemaName());
        assertEquals("tbl", defaultValue.getTableName());
        assertEquals("amount", defaultValue.getColumnName());
        assertEquals("INT", defaultValue.getColumnDataType());
        assertEquals("42", defaultValue.getDefaultValue());
        assertNull(defaultValue.getDefaultValueComputed());
        assertEquals("df_amount", defaultValue.getDefaultValueConstraintName());
    }

    @Test
    void splitAddsDefaultValueChangeForComputedDefault() throws Exception {
        Column column = column("id", "STRING");
        DatabaseFunction computed = new DatabaseFunction("uuid()");
        AddColumnConfig config = config("id", "STRING");
        config.setDefaultValueComputed(computed);

        Change[] result = split(column, allNames(), change(config));

        assertEquals(2, result.length);
        assertNull(config.getDefaultValueComputed());
        AddDefaultValueChange defaultValue = (AddDefaultValueChange) result[1];
        assertSame(computed, defaultValue.getDefaultValueComputed());
        assertNull(defaultValue.getDefaultValue());
    }

    @Test
    void splitPrefersComputedDefaultWhenBothArePresent() throws Exception {
        Column column = column("id", "STRING");
        DatabaseFunction computed = new DatabaseFunction("uuid()");
        AddColumnConfig config = config("id", "STRING");
        config.setDefaultValue("literal");
        config.setDefaultValueComputed(computed);

        Change[] result = split(column, allNames(), change(config));

        assertEquals(2, result.length);
        AddDefaultValueChange defaultValue = (AddDefaultValueChange) result[1];
        assertSame(computed, defaultValue.getDefaultValueComputed());
        assertNull(defaultValue.getDefaultValue());
    }

    @Test
    void splitAddsNotNullChangeAndClearsEmptyConstraints() throws Exception {
        Column column = column("amount", "INT");
        AddColumnConfig config = config("amount", "INT");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        constraints.setValidateNullable(true);
        constraints.setNotNullConstraintName("nn_amount");
        config.setConstraints(constraints);
        AddColumnChange change = change(config);

        Change[] result = split(column, allNames(), change);

        assertEquals(2, result.length);
        assertSame(change, result[0]);
        assertNull(config.getConstraints());
        assertNull(constraints.isNullable());
        assertNull(constraints.getNotNullConstraintName());
        AddNotNullConstraintChange notNull = (AddNotNullConstraintChange) result[1];
        assertEquals("amount", notNull.getColumnName());
        assertEquals("INT", notNull.getColumnDataType());
        assertEquals(Boolean.TRUE, notNull.getValidate());
        assertEquals("nn_amount", notNull.getConstraintName());
        assertEquals("tbl", notNull.getTableName());
        assertEquals("cat", notNull.getCatalogName());
        assertEquals("sch", notNull.getSchemaName());
    }

    @Test
    void splitKeepsConstraintsWhenNullableIsTrue() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(true);
        config.setConstraints(constraints);

        Change[] result = split(column, allNames(), change(config));

        assertEquals(1, result.length);
        assertSame(constraints, config.getConstraints());
        assertEquals(Boolean.TRUE, config.getConstraints().isNullable());
    }

    @Test
    void splitAddsNothingWhenThereIsNoDefaultAndNoNotNull() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        AddColumnChange change = change(config);

        Change[] result = split(column, allNames(), change);

        assertEquals(1, result.length);
        assertSame(change, result[0]);
        assertNull(config.getConstraints());
    }

    @Test
    void splitRemovesConstraintsWhenAllConstraintFieldsAreNull() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        config.setConstraints(new ConstraintsConfig());

        Change[] result = split(column, allNames(), change(config));

        assertEquals(1, result.length);
        assertNull(config.getConstraints());
    }

    @Test
    void splitKeepsAllNullConstraintsWhenAutoIncrementIsFalse() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        config.setAutoIncrement(false);
        config.setConstraints(new ConstraintsConfig());

        Change[] result = split(column, allNames(), change(config));

        assertEquals(1, result.length);
        assertNotNull(config.getConstraints());
        assertEquals(Boolean.FALSE, config.isAutoIncrement());
    }

    @Test
    void splitKeepsNonEmptyConstraintsAfterNotNullSplit() throws Exception {
        Column column = column("email", "STRING");
        AddColumnConfig config = config("email", "STRING");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        constraints.setUnique(true);
        config.setConstraints(constraints);

        Change[] result = split(column, allNames(), change(config));

        assertEquals(2, result.length);
        assertNotNull(config.getConstraints());
        assertEquals(Boolean.TRUE, config.getConstraints().isUnique());
        assertNull(config.getConstraints().isNullable());
        assertTrue(result[1] instanceof AddNotNullConstraintChange);
    }

    @Test
    void splitHandlesDefaultAndNotNullTogether() throws Exception {
        Column column = column("amount", "INT");
        AddColumnConfig config = config("amount", "INT");
        config.setDefaultValue("7");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        config.setConstraints(constraints);

        Change[] result = split(column, allNames(), change(config));

        assertEquals(3, result.length);
        assertTrue(result[0] instanceof AddColumnChange);
        assertTrue(result[1] instanceof AddDefaultValueChange);
        assertTrue(result[2] instanceof AddNotNullConstraintChange);
        assertNull(config.getConstraints());
        assertNull(config.getDefaultValue());
    }

    @Test
    void splitOmitsCatalogAndSchemaWhenControlFlagsAreFalse() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        config.setDefaultValue("1");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        config.setConstraints(constraints);

        Change[] result = split(column, noNames(), change(config));

        assertEquals(3, result.length);
        AddDefaultValueChange defaultValue = (AddDefaultValueChange) result[1];
        assertNull(defaultValue.getCatalogName());
        assertNull(defaultValue.getSchemaName());
        AddNotNullConstraintChange notNull = (AddNotNullConstraintChange) result[2];
        assertNull(notNull.getCatalogName());
        assertNull(notNull.getSchemaName());
        assertEquals("tbl", defaultValue.getTableName());
        assertEquals("tbl", notNull.getTableName());
    }

    @Test
    void splitWritesCatalogOnlyForCatalogOnlyControl() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        config.setDefaultValue("1");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        config.setConstraints(constraints);

        Change[] result = split(column, catalogOnly(), change(config));

        assertEquals(3, result.length);
        assertEquals("cat", ((AddDefaultValueChange) result[1]).getCatalogName());
        assertNull(((AddDefaultValueChange) result[1]).getSchemaName());
        assertEquals("cat", ((AddNotNullConstraintChange) result[2]).getCatalogName());
        assertNull(((AddNotNullConstraintChange) result[2]).getSchemaName());
    }

    @Test
    void splitWritesSchemaOnlyForSchemaOnlyControl() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        config.setDefaultValue("1");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        config.setConstraints(constraints);

        Change[] result = split(column, schemaOnly(), change(config));

        assertEquals(3, result.length);
        assertNull(((AddDefaultValueChange) result[1]).getCatalogName());
        assertEquals("sch", ((AddDefaultValueChange) result[1]).getSchemaName());
        assertNull(((AddNotNullConstraintChange) result[2]).getCatalogName());
        assertEquals("sch", ((AddNotNullConstraintChange) result[2]).getSchemaName());
    }

    // ---------------------------------------------------------------- handleDefaultValue

    @Test
    void handleDefaultValueCopiesFieldsAndClearsConfig() throws Exception {
        Column column = column("amount", "INT");
        column.setDefaultValueConstraintName("df_amount");
        AddColumnConfig config = config("amount", "INT");
        config.setDefaultValue("42");
        config.setComputed(true);

        AddDefaultValueChange result = handleDefaultValue(column, allNames(), change(config));

        assertEquals("cat", result.getCatalogName());
        assertEquals("sch", result.getSchemaName());
        assertEquals("tbl", result.getTableName());
        assertEquals("amount", result.getColumnName());
        assertEquals("INT", result.getColumnDataType());
        assertEquals("42", result.getDefaultValue());
        assertNull(result.getDefaultValueComputed());
        assertEquals("df_amount", result.getDefaultValueConstraintName());
        assertNull(config.getDefaultValue());
        assertNull(config.getDefaultValueComputed());
        assertNull(config.getComputed());
    }

    @Test
    void handleDefaultValueUsesComputedDefault() throws Exception {
        Column column = column("id", "STRING");
        DatabaseFunction computed = new DatabaseFunction("uuid()");
        AddColumnConfig config = config("id", "STRING");
        config.setDefaultValueComputed(computed);

        AddDefaultValueChange result = handleDefaultValue(column, allNames(), change(config));

        assertSame(computed, result.getDefaultValueComputed());
        assertNull(result.getDefaultValue());
        assertNull(config.getDefaultValueComputed());
    }

    @Test
    void handleDefaultValueOmitsCatalogAndSchemaWhenFlagsAreFalse() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        config.setDefaultValue("1");

        AddDefaultValueChange result = handleDefaultValue(column, noNames(), change(config));

        assertNull(result.getCatalogName());
        assertNull(result.getSchemaName());
        assertEquals("tbl", result.getTableName());
    }

    @Test
    void handleDefaultValueWritesCatalogOrSchemaIndependently() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig catalogConfig = config("c", "INT");
        catalogConfig.setDefaultValue("1");
        AddDefaultValueChange catalogResult =
                handleDefaultValue(column, catalogOnly(), change(catalogConfig));
        assertEquals("cat", catalogResult.getCatalogName());
        assertNull(catalogResult.getSchemaName());

        AddColumnConfig schemaConfig = config("c", "INT");
        schemaConfig.setDefaultValue("1");
        AddDefaultValueChange schemaResult =
                handleDefaultValue(column, schemaOnly(), change(schemaConfig));
        assertNull(schemaResult.getCatalogName());
        assertEquals("sch", schemaResult.getSchemaName());
    }

    // ---------------------------------------------------------------- handleNotNull

    @Test
    void handleNotNullClearsConstraintFieldsAndCopiesConfigType() throws Exception {
        Column column = column("amount", "INT");
        AddColumnConfig config = config("amount", "INT");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        constraints.setValidateNullable(true);
        constraints.setNotNullConstraintName("nn_amount");
        config.setConstraints(constraints);

        AddNotNullConstraintChange result = handleNotNull(column, allNames(), change(config));

        assertEquals("amount", result.getColumnName());
        assertEquals("INT", result.getColumnDataType());
        assertEquals("tbl", result.getTableName());
        assertEquals("cat", result.getCatalogName());
        assertEquals("sch", result.getSchemaName());
        assertEquals(Boolean.TRUE, result.getValidate());
        assertEquals("nn_amount", result.getConstraintName());
        assertNull(constraints.isNullable());
        assertNull(constraints.getNotNullConstraintName());
        assertEquals(Boolean.TRUE, constraints.getValidateNullable(),
                "handleNotNull must not clear the validate flag");
    }

    @Test
    void handleNotNullPassesThroughNullValidate() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        config.setConstraints(constraints);

        AddNotNullConstraintChange result = handleNotNull(column, allNames(), change(config));

        assertNull(result.getValidate());
        assertNull(result.getConstraintName());
    }

    @Test
    void handleNotNullOmitsCatalogAndSchemaWhenFlagsAreFalse() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig config = config("c", "INT");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        config.setConstraints(constraints);

        AddNotNullConstraintChange result = handleNotNull(column, noNames(), change(config));

        assertNull(result.getCatalogName());
        assertNull(result.getSchemaName());
        assertEquals("tbl", result.getTableName());
    }

    @Test
    void handleNotNullWritesCatalogOrSchemaIndependently() throws Exception {
        Column column = column("c", "INT");
        AddColumnConfig catalogConfig = config("c", "INT");
        ConstraintsConfig catalogConstraints = new ConstraintsConfig();
        catalogConstraints.setNullable(false);
        catalogConfig.setConstraints(catalogConstraints);
        AddNotNullConstraintChange catalogResult =
                handleNotNull(column, catalogOnly(), change(catalogConfig));
        assertEquals("cat", catalogResult.getCatalogName());
        assertNull(catalogResult.getSchemaName());

        AddColumnConfig schemaConfig = config("c", "INT");
        ConstraintsConfig schemaConstraints = new ConstraintsConfig();
        schemaConstraints.setNullable(false);
        schemaConfig.setConstraints(schemaConstraints);
        AddNotNullConstraintChange schemaResult =
                handleNotNull(column, schemaOnly(), change(schemaConfig));
        assertNull(schemaResult.getCatalogName());
        assertEquals("sch", schemaResult.getSchemaName());
    }

    // ---------------------------------------------------------------- createAddNotNullConstraintChange

    @Test
    void createAddNotNullConstraintChangeCopiesNameTypeValidateAndConstraintName() throws Exception {
        AddColumnConfig config = config("c", "BIGINT");
        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setValidateNullable(true);
        constraints.setNotNullConstraintName("nn_c");

        AddNotNullConstraintChange result = createAddNotNullConstraintChange(config, constraints, "nn_c");

        assertEquals("c", result.getColumnName());
        assertEquals("BIGINT", result.getColumnDataType());
        assertEquals(Boolean.TRUE, result.getValidate());
        assertEquals("nn_c", result.getConstraintName());
    }

    @Test
    void createAddNotNullConstraintChangeHandlesNullValidateAndName() throws Exception {
        AddColumnConfig config = config("c", "INT");
        ConstraintsConfig constraints = new ConstraintsConfig();

        AddNotNullConstraintChange result = createAddNotNullConstraintChange(config, constraints, null);

        assertNull(result.getValidate());
        assertNull(result.getConstraintName());
    }

    // ---------------------------------------------------------------- constraintsAreEmpty

    @Test
    void constraintsAreEmptyForNullConstraintsDependsOnAutoIncrement() {
        AddColumnConfig config = new AddColumnConfig();

        assertFalse(generator.constraintsAreEmpty(config, null), "null autoIncrement is not empty");

        config.setAutoIncrement(Boolean.FALSE);
        assertTrue(generator.constraintsAreEmpty(config, null), "explicit false autoIncrement is empty");

        config.setAutoIncrement(Boolean.TRUE);
        assertFalse(generator.constraintsAreEmpty(config, null), "true autoIncrement is not empty");
    }

    @Test
    void constraintsAreEmptyForAllNullConstraintFields() {
        assertTrue(generator.constraintsAreEmpty(new AddColumnConfig(), new ConstraintsConfig()));
    }

    @Test
    void constraintsAreEmptyWhenEachConstraintFieldIsSet() {
        AddColumnConfig plain = new AddColumnConfig();

        ConstraintsConfig nullable = new ConstraintsConfig();
        nullable.setNullable(false);
        assertFalse(generator.constraintsAreEmpty(plain, nullable));

        ConstraintsConfig notNullable = new ConstraintsConfig();
        notNullable.setNullable(true);
        assertFalse(generator.constraintsAreEmpty(plain, notNullable));

        ConstraintsConfig unique = new ConstraintsConfig();
        unique.setUnique(false);
        assertFalse(generator.constraintsAreEmpty(plain, unique));

        ConstraintsConfig primaryKey = new ConstraintsConfig();
        primaryKey.setPrimaryKey(false);
        assertFalse(generator.constraintsAreEmpty(plain, primaryKey));

        ConstraintsConfig references = new ConstraintsConfig();
        references.setReferences("other.tbl(id)");
        assertFalse(generator.constraintsAreEmpty(plain, references));

        ConstraintsConfig referencedColumns = new ConstraintsConfig();
        referencedColumns.setReferencedColumnNames("id");
        assertFalse(generator.constraintsAreEmpty(plain, referencedColumns));

        ConstraintsConfig referencedTable = new ConstraintsConfig();
        referencedTable.setReferencedTableName("other.tbl");
        assertFalse(generator.constraintsAreEmpty(plain, referencedTable));

        AddColumnConfig autoIncrement = new AddColumnConfig();
        autoIncrement.setAutoIncrement(true);
        assertFalse(generator.constraintsAreEmpty(autoIncrement, new ConstraintsConfig()));
    }

    @Test
    void constraintsAreEmptyIsFalseWhenNonNullConstraintsCarryExplicitFalseAutoIncrement() {
        AddColumnConfig config = new AddColumnConfig();
        config.setAutoIncrement(false);

        assertFalse(generator.constraintsAreEmpty(config, new ConstraintsConfig()),
                "a non-null autoIncrement field makes the allNull check false");
    }

    // ---------------------------------------------------------------- isCurrentColumnChange

    @Test
    void isCurrentColumnChangeIsFalseForNonAddColumnChange() throws Exception {
        assertFalse(isCurrentColumnChange(new CreateTableChange(), columnOnTable("c"), allNames()));
    }

    @Test
    void isCurrentColumnChangeIsTrueForFullyMatchingChange() throws Exception {
        AddColumnChange change = currentChange("c", "tbl", "cat", "sch");

        assertTrue(isCurrentColumnChange(change, columnOnTable("c"), allNames()));
        assertTrue(isCurrentColumnChange(change, columnOnTable("c"), noNames()));
    }

    @Test
    void isCurrentColumnChangeIsFalseForNameMismatch() throws Exception {
        AddColumnChange change = currentChange("other", "tbl", "cat", "sch");
        assertFalse(isCurrentColumnChange(change, columnOnTable("c"), allNames()));
    }

    @Test
    void isCurrentColumnChangeIsFalseForTableMismatch() throws Exception {
        AddColumnChange change = currentChange("c", "other", "cat", "sch");
        assertFalse(isCurrentColumnChange(change, columnOnTable("c"), allNames()));
    }

    @Test
    void schemaMismatchOnlyMattersWhenIncludeSchemaIsTrue() throws Exception {
        AddColumnChange change = currentChange("c", "tbl", "cat", "other-schema");

        assertFalse(isCurrentColumnChange(change, columnOnTable("c"), schemaOnly()));
        assertTrue(isCurrentColumnChange(change, columnOnTable("c"), noNames()));
    }

    @Test
    void catalogMismatchOnlyMattersWhenIncludeCatalogIsTrue() throws Exception {
        AddColumnChange change = currentChange("c", "tbl", "other-catalog", "sch");

        assertFalse(isCurrentColumnChange(change, columnOnTable("c"), catalogOnly()));
        assertTrue(isCurrentColumnChange(change, columnOnTable("c"), noNames()));
    }

    @Test
    void nullCatalogAndSchemaAreEqualWhenIncluded() throws Exception {
        Table table = new Table();
        table.setName("tbl");
        table.setSchema(new Schema((String) null, "sch"));
        Column column = new Column("c");
        column.setRelation(table);

        AddColumnChange change = currentChange("c", "tbl", null, "sch");

        assertTrue(isCurrentColumnChange(change, column, allNames()));
    }

    // ---------------------------------------------------------------- test double

    /** Forces the core generator to build its AddColumnChange from a preset config. */
    private static final class PresetConfigGenerator
            extends MissingColumnChangeGeneratorDatabricks {

        private final AddColumnConfig config;

        private PresetConfigGenerator(AddColumnConfig config) {
            this.config = config;
        }

        @Override
        protected AddColumnConfig createAddColumnConfig() {
            return config;
        }
    }
}
