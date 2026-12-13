package liquibase.ext.databricks.sqlgenerator;

import liquibase.database.core.SybaseASADatabase;

import liquibase.exception.Warnings;

import liquibase.statement.core.AddColumnStatement;

import liquibase.change.AddColumnConfig;
import liquibase.change.ColumnConfig;
import liquibase.database.Database;
import liquibase.database.core.MSSQLDatabase;
import liquibase.database.core.MySQLDatabase;
import liquibase.database.core.SybaseDatabase;
import liquibase.datatype.DataTypeFactory;
import liquibase.exception.DatabaseException;
import liquibase.exception.ValidationErrors;
import liquibase.Scope;
import liquibase.ext.databricks.RecordingLogService;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.ext.databricks.sqlgenerator.AddDefaultValueGeneratorDatabricks;
import liquibase.sql.Sql;
import liquibase.sqlgenerator.SqlGeneratorChain;
import liquibase.statement.DatabaseFunction;
import liquibase.statement.core.AddDefaultValueStatement;
import liquibase.statement.core.AddForeignKeyConstraintStatement;
import liquibase.statement.core.AddPrimaryKeyStatement;
import liquibase.statement.core.CreateIndexStatement;
import liquibase.statement.core.InsertOrUpdateStatement;
import liquibase.statement.core.RenameColumnStatement;
import liquibase.statement.core.SetColumnRemarksStatement;
import liquibase.statement.core.UpdateStatement;
import org.junit.jupiter.api.Test;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Path coverage for the remaining DML/DDL generators that were not covered by the
 * pre-existing tests: insertOrUpdate, update, addDefaultValue, addForeignKey,
 * addPrimaryKey, setColumnRemarks, renameColumn and createIndex (cluster-by).
 */
class DmlAndConstraintGeneratorsTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    private static String only(Sql[] sqls) {
        assertEquals(1, sqls.length);
        return sqls[0].toSql();
    }

    // ------------------------------------------------------------ insertOrUpdate

    @Test
    void remainingGeneratorPrioritiesAreDatabasePriorities() {
        assertTrue(new AddForeignKeyConstraintGeneratorDatabricks().getPriority() > 0);
        assertTrue(new AddPrimaryKeyGeneratorDatabricks().getPriority() > 0);
        assertTrue(new CreateIndexGeneratorDatabricks().getPriority() > 0);
        assertTrue(new RenameColumnGeneratorDatabricks().getPriority() > 0);
        assertTrue(new SetColumnRemarksGeneratorDatabricks().getPriority() > 0);
        assertTrue(new UpdateGeneratorDatabricks().getPriority() > 0);
    }

    @Test
    void insertOrUpdateSupportsOnlyDatabricks() {
        InsertOrUpdateGeneratorDatabricks generator = new InsertOrUpdateGeneratorDatabricks();
        assertTrue(generator.supports(new InsertOrUpdateStatement("c", "s", "t", "id"), database));
        assertFalse(generator.supports(new InsertOrUpdateStatement("c", "s", "t", "id"), mock(Database.class)));
    }

    @Test
    void insertOrUpdateGeneratesMergeWithInsertWhenNotOnlyUpdate() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("main", "schema", "my_table", "id");
        statement.addColumnValue("id", 1);
        statement.addColumnValue("name", "Alice");
        statement.addColumnValue("active", true);
        statement.addColumnValue("created", new Date(0));

        String sql = only(new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null));

        assertTrue(sql.startsWith("MERGE INTO my_table AS target USING (SELECT 1) AS source ON target.id = 1 WHEN MATCHED THEN "));
        assertTrue(sql.contains("UPDATE SET target.name = 'Alice',target.active = TRUE"));
        assertTrue(sql.contains(" WHEN NOT MATCHED THEN INSERT (id,name,active,created) VALUES (1,'Alice',TRUE,"));
    }

    @Test
    void insertOrUpdateOnlyUpdateOmitsInsertClause() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "t", "id", true);
        statement.addColumnValue("id", 1);
        statement.addColumnValue("name", "x");

        String sql = only(new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null));

        assertFalse(sql.contains("WHEN NOT MATCHED"));
        assertTrue(sql.startsWith("MERGE INTO t AS target"));
    }

    @Test
    void insertOrUpdateUpdateHandlesDisallowedColumnUpdateAndEmptyUpdateSet() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "t", "id");
        statement.addColumnValue("id", 1);
        statement.addColumnValue("name", "x");
        statement.setAllowColumnUpdate("name", false);

        String sql = only(new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null));
        assertTrue(sql.contains("WHEN MATCHED THEN UPDATE SET "));
        assertFalse(sql.contains("target.name ="));
    }

    @Test
    void insertOrUpdateConvertToStringHandlesNullsEmptyStringsStringsAndFunctions() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "t", "id");
        statement.addColumnValue("id", 1);
        statement.addColumnValue("a", null);
        statement.addColumnValue("b", "");
        statement.addColumnValue("c", "NULL");
        statement.addColumnValue("d", "null");
        statement.addColumnValue("e", "now()");
        statement.addColumnValue("f", "O'Reilly");

        String sql = only(new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null));

        assertTrue(sql.contains("UPDATE SET target.a = NULL,target.b = NULL,target.c = NULL,target.d = NULL,target.e = 'now()',target.f = 'O\\'Reilly'"),
                "actual: " + sql);
        assertTrue(sql.contains("INSERT (id,a,b,c,d,e,f) VALUES (1,NULL,NULL,NULL,NULL,'now()','O\\'Reilly')"), sql);
        assertTrue(sql.contains("target.d = NULL"), sql);
    }

    @Test
    void insertOrUpdateBooleanFalseAndNumericValues() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "t", "id");
        statement.addColumnValue("id", 1);
        statement.addColumnValue("flag", false);
        statement.addColumnValue("num", 42.5);

        String sql = only(new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null));
        assertTrue(sql.contains("FALSE"));
        assertTrue(sql.contains("42.5"));
    }

    @Test
    void insertOrUpdateWithEmptyColumnMapDoesNotThrow() {
        InsertOrUpdateStatement statement = new InsertOrUpdateStatement("c", "s", "t", "id");
        String sql = assertDoesNotThrow(() ->
                new InsertOrUpdateGeneratorDatabricks().generateSql(statement, database, null))[0].toSql();
        assertTrue(sql.contains("INSERT () VALUES ()"), sql);
    }

    // -------------------------------------------------------------------- update

    @Test
    void updateSupportsOnlyDatabricksAndEmitsSetClause() {
        UpdateGeneratorDatabricks generator = new UpdateGeneratorDatabricks();
        UpdateStatement statement = new UpdateStatement("main", "schema", "my_table");
        statement.addNewColumnValue("name", "Bob");
        statement.addNewColumnValue("count", 3);

        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));

        String sql = only(generator.generateSql(statement, database, null));
        assertEquals("UPDATE main.schema.my_table SET count = 3, name = 'Bob'", sql);
    }

    @Test
    void updateAddsWhereClauseWithParametersAndColumns() {
        UpdateStatement statement = new UpdateStatement("main", "schema", "my_table");
        statement.addNewColumnValue("name", "Bob");
        statement.setWhereClause("id = :id AND kind = :kind");
        statement.addWhereColumnName("id");
        statement.addWhereColumnName("kind");
        statement.addWhereParameters(7, "x");

        String sql = only(new UpdateGeneratorDatabricks().generateSql(statement, database, null));
        assertEquals("UPDATE main.schema.my_table SET name = 'Bob' WHERE id = :id AND kind = :kind", sql);
    }

    @Test
    void updateConvertsAllSupportedValueTypes() {
        UpdateStatement statement = new UpdateStatement("c", "s", "t");
        statement.addNewColumnValue("a", null);
        statement.addNewColumnValue("b", "NULL");
        statement.addNewColumnValue("c", "literal");
        statement.addNewColumnValue("d", "now()");
        statement.addNewColumnValue("e", 12);
        statement.addNewColumnValue("f", true);
        statement.addNewColumnValue("g", false);
        statement.addNewColumnValue("h", new java.sql.Date(0));
        statement.addNewColumnValue("j", new java.util.Date(0));
        statement.addNewColumnValue("i", new DatabaseFunction("current_date()"));

        String sql = only(new UpdateGeneratorDatabricks().generateSql(statement, database, null));
        assertTrue(sql.contains("a = NULL"));
        assertTrue(sql.contains("b = NULL"));
        assertTrue(sql.contains("c = 'literal'"));
        assertTrue(sql.contains("d = 'now()'"));
        assertTrue(sql.contains("e = 12"));
        assertTrue(sql.contains("f = TRUE"));
        assertTrue(sql.contains("g = FALSE"));
        assertTrue(sql.contains("h = '1970-01-01'"), sql);
        assertTrue(sql.contains("j = '1970-01-01'"), sql);
        assertTrue(sql.contains("i = current_date()"), sql);
    }

    @Test
    void updateWithNoValuesProducesEmptySet() {
        UpdateStatement statement = new UpdateStatement("c", "s", "t");
        assertEquals("UPDATE c.s.t SET", only(new UpdateGeneratorDatabricks().generateSql(statement, database, null)));
    }

    @Test
    void addColumnDefaultClauseDistinguishesFunctionsFromLiterals() {
        AddColumnGeneratorDatabricks generator = new AddColumnGeneratorDatabricks();

        String function = only(generator.generateSql(new AddColumnStatement(
                        "main", "schema", "my_table", "created", "TIMESTAMP", new DatabaseFunction("current_timestamp()")),
                database, null));
        assertTrue(function.contains("DEFAULT current_timestamp()"), function);

        String literal = only(generator.generateSql(new AddColumnStatement(
                        "main", "schema", "my_table", "amount", "INT", 7),
                database, null));
        assertTrue(literal.contains("DEFAULT 7"), literal);
    }

    // ----------------------------------------------------------- addDefaultValue

    @Test
    void addDefaultValueSupportsDatabricks() {
        AddDefaultValueGeneratorDatabricks generator = new AddDefaultValueGeneratorDatabricks();
        AddDefaultValueStatement statement = new AddDefaultValueStatement("c", "s", "t", "col", "INT", 1);
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertTrue(generator.getPriority() > 0);
    }

    @Test
    void addDefaultValueStripsQuotesForNumericStringAndKeepsOthersEscaped() throws Exception {
        AddDefaultValueGeneratorDatabricks generator = new AddDefaultValueGeneratorDatabricks();

        String numeric = only(generator.generateSql(
                new AddDefaultValueStatement("main", "schema", "t", "c", "INT", " '123' "), database, null));
        assertEquals("ALTER TABLE main.schema.t ALTER COLUMN c SET DEFAULT 123", numeric);

        String varchar = only(generator.generateSql(
                new AddDefaultValueStatement("main", "schema", "t", "c", "STRING", "abc"), database, null));
        assertTrue(varchar.contains("SET DEFAULT 'abc'"), varchar);
    }

    @Test
    void addDefaultValueUsesDatabaseFunctionVerbatim() {
        String sql = only(new AddDefaultValueGeneratorDatabricks().generateSql(
                new AddDefaultValueStatement("main", "schema", "t", "c", "TIMESTAMP", new DatabaseFunction("current_timestamp()")),
                database, null));
        assertEquals("ALTER TABLE main.schema.t ALTER COLUMN c SET DEFAULT current_timestamp()", sql);
    }

    @Test
    void addDefaultValueValidationRejectsFunctionDefaultsBelowVersionThree() throws Exception {
        DatabricksDatabase mocked = mock(DatabricksDatabase.class);
        when(mocked.getDatabaseMajorVersion()).thenReturn(2);
        AddDefaultValueStatement statement = new AddDefaultValueStatement("c", "s", "t", "col", "INT", new DatabaseFunction("now()"));

        ValidationErrors errors = new AddDefaultValueGeneratorDatabricks().validate(statement, mocked, null);
        assertTrue(errors.hasErrors());
        assertTrue(errors.getErrorMessages().get(0).contains("non-literal"));

        when(mocked.getDatabaseMajorVersion()).thenReturn(3);
        assertFalse(new AddDefaultValueGeneratorDatabricks().validate(statement, mocked, null).hasErrors());
    }

    @Test
    void addDefaultValueValidationSwallowsDatabaseExceptionAndLogsFine() throws Exception {
        DatabricksDatabase mocked = mock(DatabricksDatabase.class);
        when(mocked.getDatabaseMajorVersion()).thenThrow(new DatabaseException("no version"));
        AddDefaultValueStatement statement = new AddDefaultValueStatement("c", "s", "t", "col", "INT", new DatabaseFunction("now()"));
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs, () ->
                assertFalse(new AddDefaultValueGeneratorDatabricks().validate(statement, mocked, null).hasErrors()));

        assertTrue(logs.contains("Can't get default value"));
    }

    // ------------------------------------------------------- addForeignKey / PK

    @Test
    void addForeignKeyValidationCoversRequiredAndDisallowedFields() {
        AddForeignKeyConstraintGeneratorDatabricks generator = new AddForeignKeyConstraintGeneratorDatabricks();
        ColumnConfig base = new ColumnConfig();
        base.setName("id");
        ColumnConfig ref = new ColumnConfig();
        ref.setName("id");

        AddForeignKeyConstraintStatement valid = new AddForeignKeyConstraintStatement(
                "fk", "main", "schema", "child", new ColumnConfig[]{base}, "main", "schema", "parent", new ColumnConfig[]{ref});
        assertTrue(generator.supports(valid, database));
        assertFalse(generator.supports(valid, mock(Database.class)));
        assertFalse(generator.validate(valid, database, null).hasErrors());

        AddForeignKeyConstraintStatement empty = new AddForeignKeyConstraintStatement(
                null, null, null, null, null, null, null, null, null);
        assertTrue(generator.validate(empty, database, null).hasErrors());

        AddForeignKeyConstraintStatement deferrable = new AddForeignKeyConstraintStatement(
                "fk", "main", "schema", "child", new ColumnConfig[]{base}, "main", "schema", "parent", new ColumnConfig[]{ref});
        deferrable.setDeferrable(true).setInitiallyDeferred(true);
        Database noDeferrable = mock(Database.class);
        when(noDeferrable.supportsInitiallyDeferrableColumns()).thenReturn(false);
        when(noDeferrable.getShortName()).thenReturn("mock");
        AddForeignKeyConstraintStatement deferrableOnly = new AddForeignKeyConstraintStatement(
                "fk", "main", "schema", "child", new ColumnConfig[]{base}, "main", "schema", "parent", new ColumnConfig[]{ref});
        deferrableOnly.setDeferrable(true);
        assertEquals(2, generator.validate(deferrableOnly, noDeferrable, null).getErrorMessages().size());

        AddForeignKeyConstraintStatement initiallyDeferredOnly = new AddForeignKeyConstraintStatement(
                "fk", "main", "schema", "child", new ColumnConfig[]{base}, "main", "schema", "parent", new ColumnConfig[]{ref});
        initiallyDeferredOnly.setInitiallyDeferred(true);
        assertEquals(2, generator.validate(initiallyDeferredOnly, noDeferrable, null).getErrorMessages().size());

        ValidationErrors deferrableErrors = generator.validate(deferrable, noDeferrable, null);
        assertEquals(2, deferrableErrors.getErrorMessages().size(), deferrableErrors.getErrorMessages().toString());
        assertTrue(deferrableErrors.getErrorMessages().get(0).contains("initiallyDeferred is not allowed"));
        assertTrue(deferrableErrors.getErrorMessages().get(1).contains("deferrable is not allowed"));

        AddForeignKeyConstraintStatement sybaseDelete = new AddForeignKeyConstraintStatement(
                "fk", "main", "schema", "child", new ColumnConfig[]{base}, "main", "schema", "parent", new ColumnConfig[]{ref});
        sybaseDelete.setOnDelete("CASCADE");
        assertTrue(generator.validate(sybaseDelete, new SybaseDatabase(), null).hasErrors());

        SybaseASADatabase sybaseASA = new SybaseASADatabase();
        ValidationErrors asaErrors = generator.validate(valid, sybaseASA, null);
        assertTrue(asaErrors.getWarningMessages().stream()
                        .anyMatch(m -> m.contains("SQL Anywhere will apply RESTRICT")),
                asaErrors.getWarningMessages().toString());
    }

    @Test
    void addForeignKeyGeneratesAlterTableAddConstraint() {
        ColumnConfig base = new ColumnConfig();
        base.setName("parent_id");
        ColumnConfig ref = new ColumnConfig();
        ref.setName("id");
        AddForeignKeyConstraintStatement statement = new AddForeignKeyConstraintStatement(
                "fk_child_parent", "main", "schema", "child", new ColumnConfig[]{base},
                "main", "schema", "parent", new ColumnConfig[]{ref});

        assertEquals("ALTER TABLE main.schema.child ADD CONSTRAINT fk_child_parent FOREIGN KEY (parent_id) REFERENCES main.schema.parent (id)",
                only(new AddForeignKeyConstraintGeneratorDatabricks().generateSql(statement, database, null)));
    }

    @Test
    void addPrimaryKeyValidationAndSql() {
        AddPrimaryKeyGeneratorDatabricks generator = new AddPrimaryKeyGeneratorDatabricks();
        AddPrimaryKeyStatement statement = new AddPrimaryKeyStatement("main", "schema", "t", "id", "pk_t");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertFalse(generator.validate(statement, database, null).hasErrors());
        statement.setClustered(true);
        assertTrue(generator.validate(statement, database, null).hasErrors());
        assertEquals("ALTER TABLE main.schema.t ADD CONSTRAINT pk_t PRIMARY KEY (id)",
                only(generator.generateSql(statement, database, null)));

        AddPrimaryKeyStatement empty = new AddPrimaryKeyStatement(null, null, null, (String) null, (String) null);
        assertEquals(2, generator.validate(empty, database, null).getErrorMessages().size());
    }

    // --------------------------------------------- setColumnRemarks / renameColumn

    @Test
    void setColumnRemarksValidatesAndEscapes() {
        SetColumnRemarksGeneratorDatabricks generator = new SetColumnRemarksGeneratorDatabricks();
        SetColumnRemarksStatement statement = new SetColumnRemarksStatement("main", "schema", "t", "c", "it's ok");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertFalse(generator.validate(statement, database, null).hasErrors());
        assertEquals("ALTER TABLE main.schema.t ALTER COLUMN c COMMENT 'it\\'s ok'",
                only(generator.generateSql(statement, database, null)));

        SetColumnRemarksStatement missing = new SetColumnRemarksStatement(null, null, null, null, null);
        assertEquals(2, generator.validate(missing, database, null).getErrorMessages().size());

        MySQLDatabase mysql = new MySQLDatabase();
        assertTrue(generator.validate(new SetColumnRemarksStatement("c", "s", "t", "col", "r"), mysql, null).hasErrors());
        SqlGeneratorChain<SetColumnRemarksStatement> chain = mock(SqlGeneratorChain.class);
        when(chain.warn(any(), any())).thenAnswer(invocation -> new Warnings());
        Warnings mysqlWarnings = generator.warn(statement, mysql, chain);
        assertEquals(1, mysqlWarnings.getMessages().size(), mysqlWarnings.getMessages().toString());
        assertTrue(mysqlWarnings.getMessages().get(0)
                .contains("setColumnRemarks will lose primary key/autoincrement/not null/comment"));
        assertFalse(generator.warn(statement, database, chain).hasWarnings());

        MSSQLDatabase mssql = new MSSQLDatabase();
        SetColumnRemarksStatement withCatalog = new SetColumnRemarksStatement("cat", "s", "t", "col", "r");
        assertTrue(generator.validate(withCatalog, mssql, null).hasErrors());
    }

    @Test
    void renameColumnValidatesAndGeneratesSql() {
        RenameColumnGeneratorDatabricks generator = new RenameColumnGeneratorDatabricks();
        RenameColumnStatement statement = new RenameColumnStatement("main", "schema", "t", "old_col", "new_col", "INT");
        assertTrue(generator.supports(statement, database));
        assertFalse(generator.supports(statement, mock(Database.class)));
        assertFalse(generator.validate(statement, database, null).hasErrors());
        assertEquals("ALTER TABLE main.schema.t RENAME COLUMN old_col TO new_col",
                only(generator.generateSql(statement, database, null)));

        RenameColumnStatement empty = new RenameColumnStatement(null, null, null, null, null, null);
        assertEquals(3, generator.validate(empty, database, null).getErrorMessages().size());
        assertTrue(generator.validate(new RenameColumnStatement("c", "s", "t", "a", "b", null), new MySQLDatabase(), null).hasErrors());
    }

    // --------------------------------------------------------------- createIndex

    @Test
    void createIndexSupportsValidatesAndGeneratesClusterBy() {
        CreateIndexGeneratorDatabricks generator = new CreateIndexGeneratorDatabricks();
        AddColumnConfig a = new AddColumnConfig();
        a.setName("a");
        AddColumnConfig b = new AddColumnConfig();
        b.setName("b");

        CreateIndexStatement one = new CreateIndexStatement("idx", "main", "schema", "t", false, null, a);
        assertTrue(generator.supports(one, database));
        assertFalse(generator.supports(one, mock(Database.class)));
        assertFalse(generator.validate(one, database, null).hasErrors());
        assertEquals("ALTER TABLE main.schema.t CLUSTER BY (a)", only(generator.generateSql(one, database, null)));

        CreateIndexStatement many = new CreateIndexStatement("idx", "main", "schema", "t", false, null, a, b);
        assertEquals("ALTER TABLE main.schema.t CLUSTER BY (a, b)", only(generator.generateSql(many, database, null)));

        CreateIndexStatement zero = new CreateIndexStatement("idx", "main", "schema", "t", false, null);
        assertEquals("ALTER TABLE main.schema.t CLUSTER BY NONE", only(generator.generateSql(zero, database, null)));

        CreateIndexStatement empty = new CreateIndexStatement(null, null, null, null, false, null);
        assertTrue(generator.validate(empty, database, null).hasErrors());
    }

    @Test
    void createIndexWithNullColumnsThrows() {
        CreateIndexGeneratorDatabricks generator = new CreateIndexGeneratorDatabricks();
        CreateIndexStatement statement = new CreateIndexStatement("idx", "main", "schema", "t", false, null, (AddColumnConfig[]) null);
        assertThrows(NullPointerException.class, () -> generator.generateSql(statement, database, null));
    }
}
