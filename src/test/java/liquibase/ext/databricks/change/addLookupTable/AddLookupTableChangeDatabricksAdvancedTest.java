package liquibase.ext.databricks.change.addLookupTable;

import liquibase.database.core.H2Database;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.SqlStatement;
import liquibase.statement.core.AddForeignKeyConstraintStatement;
import liquibase.statement.core.AddPrimaryKeyStatement;
import liquibase.statement.core.DropForeignKeyConstraintStatement;
import liquibase.statement.core.DropTableStatement;
import liquibase.statement.core.RawParameterizedSqlStatement;
import liquibase.statement.core.SetNullableStatement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Additional AddLookupTable coverage: escaping, explicit/generated constraint names, foreign key
 * field propagation and rollback statements.
 */
class AddLookupTableChangeDatabricksAdvancedTest {

    private AddLookupTableChangeDatabricks change;
    private DatabricksDatabase database;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        change = new AddLookupTableChangeDatabricks();
        change.setExistingTableCatalogName("mainCat");
        change.setExistingTableSchemaName("existingSch");
        change.setExistingTableName("select");
        change.setExistingColumnName("from");
        change.setNewTableCatalogName("newCat");
        change.setNewTableSchemaName("newSch");
        change.setNewTableName("user");
        change.setNewColumnName("order");
        change.setNewColumnDataType("string");
    }

    @Test
    void supportsDatabricksOnly() {
        assertTrue(change.supports(database));
        assertFalse(change.supports(new H2Database()));
    }

    @Test
    void explicitConstraintNameIsReturnedUnchanged() {
        change.setConstraintName("MyConstraint");
        assertEquals("MyConstraint", change.getFinalConstraintName());
    }

    @Test
    void generatedConstraintNameIsLowerCased() {
        change.setExistingTableName("OldTable");
        change.setNewTableName("NewTable");
        assertEquals("fk_oldtable_newtable", change.getFinalConstraintName());
    }

    @Test
    void generateStatementsProducesFourStatementsWithEscapedFirstSql() {
        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(4, statements.length);
        RawParameterizedSqlStatement create = assertInstanceOf(RawParameterizedSqlStatement.class, statements[0]);
        assertEquals(
                "CREATE TABLE newCat.newSch.`user` USING delta " +
                        "TBLPROPERTIES('delta.feature.allowColumnDefaults' = 'supported', " +
                        "'delta.columnMapping.mode' = 'name')  AS SELECT DISTINCT `from` AS `order` " +
                        "FROM mainCat.existingSch.`select` WHERE `from` IS NOT NULL",
                create.getSql());
        assertInstanceOf(SetNullableStatement.class, statements[1]);
        assertInstanceOf(AddPrimaryKeyStatement.class, statements[2]);
        assertInstanceOf(AddForeignKeyConstraintStatement.class, statements[3]);
    }

    @Test
    void generateStatementsWithoutCatalogAndSchemaHasExactFirstSql() {
        change.setExistingTableCatalogName(null);
        change.setExistingTableSchemaName(null);
        change.setNewTableCatalogName(null);
        change.setNewTableSchemaName(null);
        change.setExistingTableName("oldTable");
        change.setExistingColumnName("oldColumn");
        change.setNewTableName("newTable");
        change.setNewColumnName("newColumn");

        SqlStatement[] statements = change.generateStatements(database);

        assertEquals(
                "CREATE TABLE newTable USING delta TBLPROPERTIES(" +
                        "'delta.feature.allowColumnDefaults' = 'supported', " +
                        "'delta.columnMapping.mode' = 'name')  AS SELECT DISTINCT oldColumn AS newColumn " +
                        "FROM oldTable WHERE oldColumn IS NOT NULL",
                ((RawParameterizedSqlStatement) statements[0]).getSql());
    }

    @Test
    void notNullAndPrimaryKeyStatementsReferenceTheNewLookupTable() {
        change.setConstraintName("fk_explicit");
        SqlStatement[] statements = change.generateStatements(database);

        SetNullableStatement addNotNull = (SetNullableStatement) statements[1];
        assertEquals("newSch", addNotNull.getSchemaName());
        assertEquals("user", addNotNull.getTableName());
        assertEquals("order", addNotNull.getColumnName());
        assertEquals("string", addNotNull.getColumnDataType());

        AddPrimaryKeyStatement addPrimaryKey = (AddPrimaryKeyStatement) statements[2];
        assertEquals("newSch", addPrimaryKey.getSchemaName());
        assertEquals("user", addPrimaryKey.getTableName());
        assertEquals("order", addPrimaryKey.getColumnNames());
    }

    @Test
    void foreignKeyStatementContainsGeneratedOrExplicitNameAndAllEndpoints() {
        change.setConstraintName("fk_explicit");
        AddForeignKeyConstraintStatement foreignKey =
                (AddForeignKeyConstraintStatement) change.generateStatements(database)[3];

        assertEquals("fk_explicit", foreignKey.getConstraintName());
        assertEquals("existingSch", foreignKey.getBaseTableSchemaName());
        assertEquals("select", foreignKey.getBaseTableName());
        assertEquals("from", foreignKey.getBaseColumnNames());
        assertEquals("newSch", foreignKey.getReferencedTableSchemaName());
        assertEquals("user", foreignKey.getReferencedTableName());
        assertEquals("order", foreignKey.getReferencedColumnNames());
    }

    @Test
    void generatedConstraintNameIsUsedByForeignKeyWhenConstraintNameIsNull() {
        AddForeignKeyConstraintStatement foreignKey =
                (AddForeignKeyConstraintStatement) change.generateStatements(database)[3];

        assertEquals("fk_select_user", foreignKey.getConstraintName());
    }

    @Test
    void rollbackStatementsDropTheForeignKeyAndTheLookupTable() throws Exception {
        change.setConstraintName("fk_explicit");
        SqlStatement[] rollback = change.generateRollbackStatements(database);

        assertEquals(2, rollback.length);
        DropForeignKeyConstraintStatement dropForeignKey =
                assertInstanceOf(DropForeignKeyConstraintStatement.class, rollback[0]);
        assertEquals("fk_explicit", dropForeignKey.getConstraintName());
        assertEquals("existingSch", dropForeignKey.getBaseTableSchemaName());
        assertEquals("select", dropForeignKey.getBaseTableName());

        DropTableStatement dropTable = assertInstanceOf(DropTableStatement.class, rollback[1]);
        assertEquals("newSch", dropTable.getSchemaName());
        assertEquals("user", dropTable.getTableName());
    }
}
