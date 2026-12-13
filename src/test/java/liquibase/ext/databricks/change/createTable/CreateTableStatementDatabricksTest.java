package liquibase.ext.databricks.change.createTable;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.statement.core.CreateTableStatement;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

class CreateTableStatementDatabricksTest {

    @Test
    void constructorPassesCatalogSchemaAndTableToSuperclass() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");

        assertEquals("main", statement.getCatalogName());
        assertEquals("gold", statement.getSchemaName());
        assertEquals("orders", statement.getTableName());
    }

    @Test
    void setPartitionColumnsWithNullProducesEmptyList() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");

        statement.setPartitionColumns(null);

        assertEquals(new ArrayList<>(), statement.getPartitionColumns());
    }

    @Test
    void setPartitionColumnsSplitsAndTrimsCommaSeparatedValues() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");

        statement.setPartitionColumns("p1, p2,p3");

        assertEquals(List.of("p1", "p2", "p3"), statement.getPartitionColumns());
    }

    @Test
    void setClusterColumnsWithNullProducesEmptyList() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");

        statement.setClusterColumns(null);

        assertEquals(new ArrayList<>(), statement.getClusterColumns());
    }

    @Test
    void setClusterColumnsSplitsAndTrimsCommaSeparatedValues() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");

        statement.setClusterColumns("c1, c2,c3");

        assertEquals(List.of("c1", "c2", "c3"), statement.getClusterColumns());
    }

    @Test
    void tableFormatAndLocationRoundTrip() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");

        statement.setTableFormat("delta");
        statement.setTableLocation("/tmp/table");

        assertEquals("delta", statement.getTableFormat());
        assertEquals("/tmp/table", statement.getTableLocation());
    }

    @Test
    void extendedTablePropertiesAreStoredAndReturned() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");
        ExtendedTableProperties properties = new ExtendedTableProperties();
        properties.setTblProperties("'x'='y'");

        statement.setExtendedTableProperties(properties);

        assertSame(properties, statement.getExtendedTableProperties());
    }

    @Test
    void statementIsAssignableToCoreCreateTableStatement() {
        CreateTableStatementDatabricks statement =
                new CreateTableStatementDatabricks("main", "gold", "orders");
        CreateTableStatement core = statement;
        assertSame(statement, core);
        assertEquals("orders", core.getTableName());
    }

    @Test
    void extendedTablePropertiesAllArgsConstructorAndAccessors() {
        ExtendedTableProperties properties = new ExtendedTableProperties(
                "delta", "/tmp/table", "'x'='y'", "c1,c2", "p1,p2");

        assertEquals("delta", properties.getTableFormat());
        assertEquals("/tmp/table", properties.getTableLocation());
        assertEquals("'x'='y'", properties.getTblProperties());
        assertEquals("c1,c2", properties.getClusterColumns());
        assertEquals("p1,p2", properties.getPartitionColumns());

        properties.setTableFormat("parquet");
        properties.setTableLocation("/other");
        properties.setTblProperties("'a'='b'");
        properties.setClusterColumns("c3");
        properties.setPartitionColumns("p3");
        assertEquals("parquet", properties.getTableFormat());
        assertEquals("/other", properties.getTableLocation());
        assertEquals("'a'='b'", properties.getTblProperties());
        assertEquals("c3", properties.getClusterColumns());
        assertEquals("p3", properties.getPartitionColumns());
    }

    @Test
    void extendedTablePropertiesNoArgsConstructorLeavesFieldsNull() {
        ExtendedTableProperties properties = new ExtendedTableProperties();

        assertNull(properties.getTableFormat());
        assertNull(properties.getTableLocation());
        assertNull(properties.getTblProperties());
        assertNull(properties.getClusterColumns());
        assertNull(properties.getPartitionColumns());
    }

    @Test
    void extendedTablePropertiesSerializationContract() {
        ExtendedTableProperties properties = new ExtendedTableProperties();

        assertEquals("extendedTableProperties", properties.getSerializedObjectName());
        assertEquals("http://www.liquibase.org/xml/ns/databricks",
                properties.getSerializedObjectNamespace());
    }

    @Test
    void statementIsGeneratedForDatabricksDatabase() {
        CreateTableChangeDatabricks change = new CreateTableChangeDatabricks();
        change.setTableName("orders");
        change.setTableFormat("delta");
        change.setClusterColumns("id");

        CreateTableStatementDatabricks generated =
                (CreateTableStatementDatabricks) change.generateCreateTableStatement();

        assertEquals("delta", generated.getTableFormat());
        assertEquals(List.of("id"), generated.getClusterColumns());
        assertEquals("orders", generated.getTableName());
        // sanity: the real database can be used without a connection
        assertEquals("databricks", new DatabricksDatabase().getShortName());
    }
}
