package liquibase.ext.databricks.snapshot.jvm;

import liquibase.database.Database;
import liquibase.database.DatabaseConnection;
import liquibase.database.core.Db2zDatabase;
import liquibase.database.core.MSSQLDatabase;
import liquibase.database.core.OracleDatabase;
import liquibase.database.core.SybaseDatabase;
import liquibase.database.jvm.JdbcConnection;
import liquibase.exception.DatabaseException;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.snapshot.CachedRow;
import liquibase.snapshot.JdbcDatabaseSnapshot;
import liquibase.snapshot.SnapshotControl;
import liquibase.snapshot.SnapshotGenerator;
import liquibase.snapshot.jvm.ForeignKeySnapshotGenerator;
import liquibase.structure.DatabaseObject;
import liquibase.structure.core.Catalog;
import liquibase.structure.core.Column;
import liquibase.structure.core.ForeignKey;
import liquibase.structure.core.ForeignKeyConstraintType;
import liquibase.structure.core.Schema;
import liquibase.structure.core.Table;
import org.junit.jupiter.api.Test;

import java.sql.DatabaseMetaData;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Coverage tests for {@link ForeignKeySnapshotGeneratorDatabricks}.
 * All databases are created without a JDBC connection.
 */
class ForeignKeySnapshotGeneratorDatabricksTest {

    private static final String CATALOG = "main";
    private static final String SCHEMA = "test_schema";
    private static final String CHILD_TABLE = "child_table";
    private static final String PARENT_TABLE = "parent_table";

    private final ForeignKeySnapshotGeneratorDatabricks generator =
            new ForeignKeySnapshotGeneratorDatabricks();

    // ------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------

    private static DatabricksDatabase databricks() {
        DatabricksDatabase database = new DatabricksDatabase();
        database.setDefaultCatalogName(CATALOG);
        database.setDefaultSchemaName(SCHEMA);
        database.setCaseSensitive(false);
        return database;
    }

    private static OracleDatabase oracle() {
        OracleDatabase database = new OracleDatabase();
        database.setCaseSensitive(false);
        return database;
    }

    private static Table childTable() {
        Table table = new Table();
        table.setName(CHILD_TABLE);
        table.setSchema(new Schema(new Catalog(CATALOG), SCHEMA));
        return table;
    }

    private static ForeignKey fkExample(String name) {
        ForeignKey foreignKey = new ForeignKey();
        foreignKey.setName(name);
        foreignKey.setForeignKeyTable(childTable());
        return foreignKey;
    }

    private static CachedRow row(String fkName, Integer updateRule, Integer deleteRule,
                                 short deferrability, String validate) {
        return row(fkName, "child_id", updateRule, deleteRule, deferrability, validate);
    }

    private static CachedRow row(String fkName, String fkColumnName, Integer updateRule, Integer deleteRule,
                                 short deferrability, String validate) {
        Map<String, Object> values = new HashMap<>();
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_FKTABLE_CAT, CATALOG);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_FKTABLE_SCHEM, SCHEMA);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_FKTABLE_NAME, CHILD_TABLE);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_FKCOLUMN_NAME, fkColumnName);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_PKTABLE_CAT, CATALOG);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_PKTABLE_SCHEM, SCHEMA);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_PKTABLE_NAME, PARENT_TABLE);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_PKCOLUMN_NAME, "id");
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_UPDATE_RULE, updateRule);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_DELETE_RULE, deleteRule);
        values.put(ForeignKeySnapshotGeneratorDatabricks.METADATA_DEFERRABILITY, deferrability);
        values.put("FK_VALIDATE", validate);
        values.put("FK_NAME", fkName);
        return new CachedRow(values);
    }

    private static Set<ForeignKey> emptyForeignKeys() {
        return new HashSet<>();
    }

    private static final class SnapshotFixture {
        private final JdbcDatabaseSnapshot snapshot;
        private final JdbcDatabaseSnapshot.CachingDatabaseMetaData metaData;

        private SnapshotFixture(JdbcDatabaseSnapshot snapshot,
                                JdbcDatabaseSnapshot.CachingDatabaseMetaData metaData) {
            this.snapshot = snapshot;
            this.metaData = metaData;
        }
    }

    private static SnapshotFixture fixture(Database database, List<CachedRow> rows) throws Exception {
        return fixture(database, rows, emptyForeignKeys());
    }

    private static SnapshotFixture fixture(Database database, List<CachedRow> rows,
                                           Set<ForeignKey> existing) throws Exception {
        JdbcDatabaseSnapshot snapshot = mock(JdbcDatabaseSnapshot.class);
        SnapshotControl control = mock(SnapshotControl.class);
        JdbcDatabaseSnapshot.CachingDatabaseMetaData metaData =
                mock(JdbcDatabaseSnapshot.CachingDatabaseMetaData.class);

        lenient().when(control.shouldInclude(ForeignKey.class)).thenReturn(true);
        lenient().when(snapshot.getSnapshotControl()).thenReturn(control);
        lenient().when(snapshot.getDatabase()).thenReturn(database);
        lenient().when(snapshot.get(ForeignKey.class)).thenReturn(existing);
        lenient().when(snapshot.getMetaDataFromCache()).thenReturn(metaData);
        lenient().when(metaData.getForeignKeys(any(), any(), any(), any())).thenReturn(rows);

        return new SnapshotFixture(snapshot, metaData);
    }

    private ForeignKey snapshotSingleForeignKey(Database database, short deferrability) throws Exception {
        SnapshotFixture fixture = fixture(database,
                List.of(row("fk_child_parent", 0, 0, deferrability, "")));
        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        return (ForeignKey) result;
    }

    // ------------------------------------------------------------------
    // getPriority / replaces
    // ------------------------------------------------------------------

    @Test
    void getPriorityDatabricksDatabaseAddsDatabasePriority() {
        DatabricksDatabase database = databricks();

        assertEquals(SnapshotGenerator.PRIORITY_DEFAULT + SnapshotGenerator.PRIORITY_DATABASE,
                generator.getPriority(ForeignKey.class, database));
        assertEquals(SnapshotGenerator.PRIORITY_ADDITIONAL + SnapshotGenerator.PRIORITY_DATABASE,
                generator.getPriority(Table.class, database));
    }

    @Test
    void getPriorityNonDatabricksDatabaseReturnsNone() {
        assertEquals(SnapshotGenerator.PRIORITY_NONE,
                generator.getPriority(ForeignKey.class, oracle()));
        assertEquals(SnapshotGenerator.PRIORITY_NONE,
                generator.getPriority(Table.class, new MSSQLDatabase()));
    }

    @Test
    void replacesReturnsCoreForeignKeySnapshotGenerator() {
        assertArrayEquals(new Class[]{ForeignKeySnapshotGenerator.class}, generator.replaces());
    }

    // ------------------------------------------------------------------
    // addTo
    // ------------------------------------------------------------------

    @Test
    void addToSnapshotControlExcludesForeignKeysReturnsEarly() throws Exception {
        JdbcDatabaseSnapshot snapshot = mock(JdbcDatabaseSnapshot.class);
        SnapshotControl control = mock(SnapshotControl.class);
        when(control.shouldInclude(ForeignKey.class)).thenReturn(false);
        when(snapshot.getSnapshotControl()).thenReturn(control);

        Table table = childTable();
        generator.addTo(table, snapshot);

        assertTrue(table.getOutgoingForeignKeys().isEmpty());
        verify(snapshot, never()).getDatabase();
    }

    @Test
    void addToNonTableObjectIsNoOp() throws Exception {
        JdbcDatabaseSnapshot snapshot = mock(JdbcDatabaseSnapshot.class);
        SnapshotControl control = mock(SnapshotControl.class);
        when(control.shouldInclude(ForeignKey.class)).thenReturn(true);
        when(snapshot.getSnapshotControl()).thenReturn(control);

        Column column = new Column();
        column.setName("some_column");
        generator.addTo(column, snapshot);

        verify(snapshot, never()).getDatabase();
    }

    @Test
    void addToTableWithForeignKeyMetadataAddsForeignKey() throws Exception {
        SnapshotFixture fixture = fixture(databricks(), List.of(row("fk_child_parent", 0, 0, (short) 0, "")));
        Table table = childTable();

        generator.addTo(table, fixture.snapshot);

        assertEquals(1, table.getOutgoingForeignKeys().size());
        assertEquals("fk_child_parent", table.getOutgoingForeignKeys().get(0).getName());
    }

    @Test
    void addToDuplicateForeignKeyNameOnlyFirstIsAdded() throws Exception {
        SnapshotFixture fixture = fixture(databricks(), List.of(
                row("fk_duplicate", 0, 0, (short) 0, ""),
                row("fk_duplicate", 0, 0, (short) 0, "")));
        Table table = childTable();

        generator.addTo(table, fixture.snapshot);

        assertEquals(1, table.getOutgoingForeignKeys().size());
    }

    @Test
    void addToMetadataLookupFailureWrappedInDatabaseException() throws Exception {
        SnapshotFixture fixture = fixture(databricks(), List.of(row("fk_child_parent", 0, 0, (short) 0, "")));
        when(fixture.metaData.getForeignKeys(any(), any(), any(), any()))
                .thenThrow(new DatabaseException("metadata failure"));

        Table table = childTable();
        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> generator.addTo(table, fixture.snapshot));

        assertNotNull(exception.getCause());
        assertEquals("metadata failure", exception.getCause().getMessage());
    }

    // ------------------------------------------------------------------
    // snapshotObject
    // ------------------------------------------------------------------

    @Test
    void snapshotObjectPopulatesAllForeignKeyMetadataAndLeavesValidationAtDefault() throws Exception {
        SnapshotFixture fixture = fixture(databricks(),
                List.of(row("fk_child_parent", 0, 2, (short) 0, "VALIDATED")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertEquals("fk_child_parent", foreignKey.getName());
        assertEquals(CHILD_TABLE, foreignKey.getForeignKeyTable().getName());
        assertEquals(PARENT_TABLE, foreignKey.getPrimaryKeyTable().getName());
        assertEquals("child_id", foreignKey.getForeignKeyColumns().get(0).getName());
        assertEquals("id", foreignKey.getPrimaryKeyColumns().get(0).getName());
        assertEquals(ForeignKeyConstraintType.importedKeyCascade, foreignKey.getUpdateRule());
        assertEquals(ForeignKeyConstraintType.importedKeySetNull, foreignKey.getDeleteRule());
        assertFalse(foreignKey.isDeferrable());
        assertFalse(foreignKey.isInitiallyDeferred());
        assertTrue(foreignKey.shouldValidate());
    }

    @Test
    void snapshotObjectCaseSensitiveDatabaseNameMismatchReturnsNull() throws Exception {
        DatabricksDatabase database = databricks();
        database.setCaseSensitive(true);
        SnapshotFixture fixture = fixture(database,
                List.of(row("some_other_fk", 0, 0, (short) 0, "")));

        assertNull(generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot));
    }

    @Test
    void snapshotObjectCaseSensitiveDatabaseNameMatchReturnsForeignKey() throws Exception {
        DatabricksDatabase database = databricks();
        database.setCaseSensitive(true);
        SnapshotFixture fixture = fixture(database,
                List.of(row("FK_CHILD_PARENT", 0, 0, (short) 0, "")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);
        assertEquals("FK_CHILD_PARENT", foreignKey.getName());
    }

    @Test
    @SuppressWarnings("unchecked")
    void snapshotObjectForeignKeyAlreadyInSnapshotReturnsNull() throws Exception {
        Set<ForeignKey> existing = mock(Set.class);
        when(existing.contains(any(ForeignKey.class))).thenReturn(true);
        SnapshotFixture fixture = fixture(databricks(),
                List.of(row("fk_child_parent", 0, 0, (short) 0, "")), existing);

        assertNull(generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot));
    }

    @Test
    void snapshotObjectDuplicateColumnBreaksAndKeepsSingleColumn() throws Exception {
        SnapshotFixture fixture = fixture(databricks(), List.of(
                row("fk_child_parent", "child_id", 0, 0, (short) 0, ""),
                row("fk_child_parent", "child_id", 0, 0, (short) 0, "")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertEquals(1, foreignKey.getForeignKeyColumns().size());
        assertEquals(1, foreignKey.getPrimaryKeyColumns().size());
    }

    @Test
    void snapshotObjectTwoDistinctColumnsForSameForeignKeyAddsBoth() throws Exception {
        SnapshotFixture fixture = fixture(databricks(), List.of(
                row("fk_child_parent", "child_id", 0, 0, (short) 0, ""),
                row("fk_child_parent", "other_id", 0, 0, (short) 0, "")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertEquals(2, foreignKey.getForeignKeyColumns().size());
        assertEquals("child_id", foreignKey.getForeignKeyColumns().get(0).getName());
        assertEquals("other_id", foreignKey.getForeignKeyColumns().get(1).getName());
    }

    @Test
    void snapshotObjectDb2zSkipsUpdateRule() throws Exception {
        Db2zDatabase database = new Db2zDatabase();
        database.setCaseSensitive(false);
        SnapshotFixture fixture = fixture(database,
                List.of(row("fk_child_parent", 0, 0, (short) 0, "")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertNull(foreignKey.getUpdateRule());
        assertEquals(ForeignKeyConstraintType.importedKeyCascade, foreignKey.getDeleteRule());
    }

    @Test
    void snapshotObjectDeferrabilityZeroAndNotDeferrableAreFalseFalse() throws Exception {
        ForeignKey zero = snapshotSingleForeignKey(databricks(), (short) 0);
        assertFalse(zero.isDeferrable());
        assertFalse(zero.isInitiallyDeferred());

        ForeignKey notDeferrable = snapshotSingleForeignKey(databricks(),
                (short) DatabaseMetaData.importedKeyNotDeferrable);
        assertFalse(notDeferrable.isDeferrable());
        assertFalse(notDeferrable.isInitiallyDeferred());
    }

    @Test
    void snapshotObjectDeferrabilityInitiallyDeferredAreTrueTrue() throws Exception {
        ForeignKey foreignKey = snapshotSingleForeignKey(databricks(),
                (short) DatabaseMetaData.importedKeyInitiallyDeferred);
        assertTrue(foreignKey.isDeferrable());
        assertTrue(foreignKey.isInitiallyDeferred());
    }

    @Test
    void snapshotObjectDeferrabilityInitiallyImmediateAreTrueFalse() throws Exception {
        ForeignKey foreignKey = snapshotSingleForeignKey(databricks(),
                (short) DatabaseMetaData.importedKeyInitiallyImmediate);
        assertTrue(foreignKey.isDeferrable());
        assertFalse(foreignKey.isInitiallyDeferred());
    }

    @Test
    void snapshotObjectUnknownDeferrabilityWrappedRuntimeException() {
        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> snapshotSingleForeignKey(databricks(), (short) 99));

        assertInstanceOf(RuntimeException.class, exception.getCause());
        assertTrue(exception.getCause().getMessage().contains("Unknown deferrability"));
    }

    @Test
    void snapshotObjectNullUpdateRuleDefaultsToNoAction() throws Exception {
        SnapshotFixture fixture = fixture(databricks(),
                List.of(row("fk_child_parent", null, 1, (short) 0, "")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertEquals(ForeignKeyConstraintType.importedKeyNoAction, foreignKey.getUpdateRule());
        assertEquals(ForeignKeyConstraintType.importedKeyRestrict, foreignKey.getDeleteRule());
    }

    @Test
    void snapshotObjectStandardRuleValuesAreMappedForUpdateAndDelete() throws Exception {
        int[] jdbcValues = {
                DatabaseMetaData.importedKeyCascade,
                DatabaseMetaData.importedKeyRestrict,
                DatabaseMetaData.importedKeySetNull,
                DatabaseMetaData.importedKeyNoAction,
                DatabaseMetaData.importedKeySetDefault
        };
        ForeignKeyConstraintType[] expected = {
                ForeignKeyConstraintType.importedKeyCascade,
                ForeignKeyConstraintType.importedKeyRestrict,
                ForeignKeyConstraintType.importedKeySetNull,
                ForeignKeyConstraintType.importedKeyNoAction,
                ForeignKeyConstraintType.importedKeySetDefault
        };

        for (int i = 0; i < jdbcValues.length; i++) {
            SnapshotFixture fixture = fixture(databricks(),
                    List.of(row("fk_child_parent", jdbcValues[i], jdbcValues[i], (short) 0, "")));
            DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
            ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

            assertEquals(expected[i], foreignKey.getUpdateRule(), "update rule for " + jdbcValues[i]);
            assertEquals(expected[i], foreignKey.getDeleteRule(), "delete rule for " + jdbcValues[i]);
        }
    }

    @Test
    void snapshotObjectMssqlRestrictMapsToNoAction() throws Exception {
        MSSQLDatabase database = new MSSQLDatabase();
        database.setCaseSensitive(false);
        SnapshotFixture fixture = fixture(database,
                List.of(row("fk_child_parent", DatabaseMetaData.importedKeyRestrict,
                        DatabaseMetaData.importedKeyRestrict, (short) 0, "")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertEquals(ForeignKeyConstraintType.importedKeyNoAction, foreignKey.getUpdateRule());
        assertEquals(ForeignKeyConstraintType.importedKeyNoAction, foreignKey.getDeleteRule());
    }

    @Test
    void snapshotObjectNonOracleIgnoresValidationFlag() throws Exception {
        SnapshotFixture fixture = fixture(databricks(),
                List.of(row("fk_child_parent", 0, 0, (short) 0, "VALIDATED")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertTrue(foreignKey.shouldValidate());
    }

    @Test
    void snapshotObjectOracleValidatedSetsShouldValidate() throws Exception {
        SnapshotFixture fixture = fixture(oracle(),
                List.of(row("fk_child_parent", 0, 0, (short) 0, "  VALIDATED  ")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertTrue(foreignKey.shouldValidate());
    }

    @Test
    void snapshotObjectOracleNotValidatedSetsShouldValidateFalse() throws Exception {
        SnapshotFixture fixture = fixture(oracle(),
                List.of(row("fk_child_parent", 0, 0, (short) 0, "NOT VALIDATED")));

        DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
        ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

        assertFalse(foreignKey.shouldValidate());
    }

    @Test
    void snapshotObjectOracleEmptyOrNullValidationLeavesShouldValidateUnchanged() throws Exception {
        OracleDatabase database = oracle();
        for (String validate : Arrays.asList("", null)) {
            SnapshotFixture fixture = fixture(database,
                    List.of(row("fk_child_parent", 0, 0, (short) 0, validate)));

            DatabaseObject result = generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot);
            ForeignKey foreignKey = assertInstanceOf(ForeignKey.class, result);

            assertTrue(foreignKey.shouldValidate());
        }
    }

    @Test
    void snapshotObjectMetadataLookupFailureWrappedInDatabaseException() throws Exception {
        SnapshotFixture fixture = fixture(databricks(),
                List.of(row("fk_child_parent", 0, 0, (short) 0, "")));
        when(fixture.metaData.getForeignKeys(any(), any(), any(), any()))
                .thenThrow(new DatabaseException("cache failure"));

        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot));

        assertNotNull(exception.getCause());
        assertEquals("cache failure", exception.getCause().getMessage());
    }

    @Test
    void snapshotObjectCacheAccessFailureWrappedInDatabaseException() throws Exception {
        SnapshotFixture fixture = fixture(databricks(),
                List.of(row("fk_child_parent", 0, 0, (short) 0, "")));
        when(fixture.snapshot.getMetaDataFromCache()).thenThrow(new SQLException("cache unavailable"));

        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> generator.snapshotObject(fkExample("fk_child_parent"), fixture.snapshot));

        assertInstanceOf(SQLException.class, exception.getCause());
    }

    // ------------------------------------------------------------------
    // convertToForeignKeyConstraintType
    // ------------------------------------------------------------------

    @Test
    void convertToForeignKeyConstraintTypeNullReturnsNoAction() throws Exception {
        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(null, databricks()));
    }

    @Test
    void convertToForeignKeyConstraintTypeStandardJdbcValuesAreMapped() throws Exception {
        int[] jdbcValues = {
                DatabaseMetaData.importedKeyCascade,
                DatabaseMetaData.importedKeyRestrict,
                DatabaseMetaData.importedKeySetNull,
                DatabaseMetaData.importedKeyNoAction,
                DatabaseMetaData.importedKeySetDefault
        };
        ForeignKeyConstraintType[] expected = {
                ForeignKeyConstraintType.importedKeyCascade,
                ForeignKeyConstraintType.importedKeyRestrict,
                ForeignKeyConstraintType.importedKeySetNull,
                ForeignKeyConstraintType.importedKeyNoAction,
                ForeignKeyConstraintType.importedKeySetDefault
        };

        for (int i = 0; i < jdbcValues.length; i++) {
            assertEquals(expected[i],
                    generator.convertToForeignKeyConstraintType(jdbcValues[i], databricks()));
        }
    }

    @Test
    void convertToForeignKeyConstraintTypeDeferrabilityConstantsAreUnknown() {
        for (int jdbcValue : new int[]{
                DatabaseMetaData.importedKeyInitiallyDeferred,
                DatabaseMetaData.importedKeyInitiallyImmediate,
                DatabaseMetaData.importedKeyNotDeferrable,
                99}) {
            assertThrows(DatabaseException.class,
                    () -> generator.convertToForeignKeyConstraintType(jdbcValue, databricks()));
        }
    }

    @Test
    void convertToForeignKeyConstraintTypeMssqlRestrictMapsToNoAction() throws Exception {
        MSSQLDatabase database = new MSSQLDatabase();
        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(DatabaseMetaData.importedKeyRestrict, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeSybaseReturnsNull() throws Exception {
        assertNull(generator.convertToForeignKeyConstraintType(0, new SybaseDatabase()));
    }

    @Test
    void convertToForeignKeyConstraintTypeUnknownValueThrowsDatabaseException() {
        assertThrows(DatabaseException.class,
                () -> generator.convertToForeignKeyConstraintType(42, databricks()));
    }

    // --- driverUsesSpFkeys branches, exercised through the protected converter ---

    @Test
    void convertToForeignKeyConstraintTypeMssqlOldMicrosoftDriverUsesSpFkeysMapping() throws Exception {
        MSSQLDatabase database = mssqlDatabaseWithDriver("Microsoft", 6, 2);

        assertEquals(ForeignKeyConstraintType.importedKeyCascade,
                generator.convertToForeignKeyConstraintType(0, database));
        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(1, database));
        assertEquals(ForeignKeyConstraintType.importedKeySetNull,
                generator.convertToForeignKeyConstraintType(2, database));
        assertEquals(ForeignKeyConstraintType.importedKeySetDefault,
                generator.convertToForeignKeyConstraintType(3, database));
        assertThrows(DatabaseException.class,
                () -> generator.convertToForeignKeyConstraintType(4, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeMssql5DriverUsesSpFkeysMapping() throws Exception {
        MSSQLDatabase database = mssqlDatabaseWithDriver("Microsoft", 5, 0);

        assertEquals(ForeignKeyConstraintType.importedKeyCascade,
                generator.convertToForeignKeyConstraintType(0, database));
        assertEquals(ForeignKeyConstraintType.importedKeySetDefault,
                generator.convertToForeignKeyConstraintType(3, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeMssql638DriverUsesStandardMapping() throws Exception {
        MSSQLDatabase database = mssqlDatabaseWithDriver("Microsoft", 6, 3);

        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(3, database));
        assertEquals(ForeignKeyConstraintType.importedKeySetDefault,
                generator.convertToForeignKeyConstraintType(4, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeMssql7DriverUsesStandardMapping() throws Exception {
        MSSQLDatabase database = mssqlDatabaseWithDriver("Microsoft", 7, 0);

        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(3, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeMssqlNonMicrosoftDriverUsesStandardMapping() throws Exception {
        MSSQLDatabase database = mssqlDatabaseWithDriver("SomeOtherDriver", 6, 2);

        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(3, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeMssqlNonJdbcConnectionUsesStandardMapping() throws Exception {
        MSSQLDatabase database = mock(MSSQLDatabase.class);
        when(database.getConnection()).thenReturn(mock(DatabaseConnection.class));

        assertEquals(ForeignKeyConstraintType.importedKeyNoAction,
                generator.convertToForeignKeyConstraintType(3, database));
        assertEquals(ForeignKeyConstraintType.importedKeySetDefault,
                generator.convertToForeignKeyConstraintType(4, database));
    }

    @Test
    void convertToForeignKeyConstraintTypeMssqlDriverMetadataFailureWrappedInDatabaseException() throws Exception {
        MSSQLDatabase database = mock(MSSQLDatabase.class);
        JdbcConnection connection = mock(JdbcConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        when(database.getConnection()).thenReturn(connection);
        when(connection.getMetaData()).thenReturn(metaData);
        when(metaData.getDriverName()).thenThrow(new SQLException("driver metadata failure"));

        DatabaseException exception = assertThrows(DatabaseException.class,
                () -> generator.convertToForeignKeyConstraintType(0, database));

        assertInstanceOf(SQLException.class, exception.getCause());
    }

    private static MSSQLDatabase mssqlDatabaseWithDriver(String driverName, int major, int minor)
            throws Exception {
        MSSQLDatabase database = mock(MSSQLDatabase.class);
        JdbcConnection connection = mock(JdbcConnection.class);
        DatabaseMetaData metaData = mock(DatabaseMetaData.class);
        when(database.getConnection()).thenReturn(connection);
        when(connection.getMetaData()).thenReturn(metaData);
        when(metaData.getDriverName()).thenReturn(driverName);
        when(metaData.getDriverMajorVersion()).thenReturn(major);
        when(metaData.getDriverMinorVersion()).thenReturn(minor);
        return database;
    }
}
