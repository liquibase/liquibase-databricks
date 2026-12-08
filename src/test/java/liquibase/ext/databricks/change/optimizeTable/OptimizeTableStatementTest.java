package liquibase.ext.databricks.change.optimizeTable;

import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OptimizeTableStatementTest {

    private OptimizeTableStatement statement;

    @BeforeEach
    void setUp() {
        statement = new OptimizeTableStatement();
    }

    @Test
    void defaultZorderColumnsIsEmptyArrayList() {
        assertEquals(new ArrayList<>(), statement.getZorderColumns());
        assertTrue(statement.getZorderColumns().isEmpty());
    }

    @Test
    void setZorderColumnsWithNullStringResetsToEmptyList() {
        statement.setZorderColumns((String) null);

        assertEquals(new ArrayList<>(), statement.getZorderColumns());
    }

    @Test
    void setZorderColumnsWithStringSplitsOnCommaAndTrimsWhitespace() {
        statement.setZorderColumns("a, b ,c");

        assertEquals(List.of("a", "b", "c"), statement.getZorderColumns());
    }

    @Test
    void setZorderColumnsWithEmptyStringProducesSingleEmptyElement() {
        statement.setZorderColumns("");

        assertEquals(List.of(""), statement.getZorderColumns());
    }

    @Test
    void setZorderColumnsWithArrayListStoresTheSameInstance() {
        ArrayList<String> zorder = new ArrayList<>(List.of("x", "y"));
        statement.setZorderColumns(zorder);

        assertSame(zorder, statement.getZorderColumns());
    }

    @Test
    void sqlGenerationUsesParsedZorderColumns() {
        statement.setCatalogName("main");
        statement.setSchemaName("gold");
        statement.setTableName("orders");
        statement.setZorderColumns("a,b,c");

        Sql[] sql = new OptimizeTableGenerator().generateSql(statement, new DatabricksDatabase(), null);

        assertEquals("OPTIMIZE main.gold.orders ZORDER BY (a, b, c)", sql[0].toSql());
    }
}
