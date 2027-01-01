package liquibase.ext.databricks.sqlgenerator;

import liquibase.exception.ValidationErrors;
import liquibase.ext.databricks.change.alterCluster.AlterClusterDatabricksStatement;
import liquibase.ext.databricks.change.alterCluster.ColumnConfig;
import liquibase.ext.databricks.change.alterCluster.NoneConfig;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.sql.Sql;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AlterClusterGeneratorDatabricksTest {

    private final DatabricksDatabase database = new DatabricksDatabase();

    private static String only(Sql[] sqls) {
        assertEquals(1, sqls.length);
        return sqls[0].toSql();
    }

    @Test
    void coversValidationAndSqlBranches() {
        AlterClusterGeneratorDatabricks generator = new AlterClusterGeneratorDatabricks();
        AlterClusterDatabricksStatement statement = new AlterClusterDatabricksStatement("my_table", "main", "schema");

        ValidationErrors noOptions = generator.validate(statement, database, null);
        assertTrue(noOptions.hasErrors());

        // clusterBy non-empty and none == "true" -> valid
        NoneConfig none = new NoneConfig();
        none.setNone("true");
        statement.setClusterBy(Collections.singletonList(none));
        assertFalse(generator.validate(statement, database, null).hasErrors());
        assertEquals("ALTER TABLE main.schema.my_table CLUSTER BY NONE",
                only(generator.generateSql(statement, database, null)));

        // none="" or any non-"true" value -> error
        none.setNone("false");
        ValidationErrors invalidNone = generator.validate(statement, database, null);
        assertTrue(invalidNone.hasErrors());
        assertTrue(invalidNone.getErrorMessages().get(0).contains("none=\"true\""));

        // empty clusterBy list -> error
        statement.setClusterBy(new ArrayList<>());
        assertTrue(generator.validate(statement, database, null).hasErrors());

        // none = null -> NullPointerException boundary in the current implementation
        NoneConfig nullNone = new NoneConfig();
        statement.setClusterBy(Collections.singletonList(nullNone));
        assertThrows(NullPointerException.class, () -> generator.validate(statement, database, null));

        // columns path trims the trailing comma and supports one/many columns
        ColumnConfig first = new ColumnConfig();
        first.setName("a");
        ColumnConfig second = new ColumnConfig();
        second.setName("b");
        statement.setColumns(Arrays.asList(first, second));
        statement.setClusterBy(null);
        assertEquals("ALTER TABLE main.schema.my_table CLUSTER BY (a,b)",
                only(generator.generateSql(statement, database, null)));

        statement.setColumns(Collections.singletonList(first));
        assertEquals("ALTER TABLE main.schema.my_table CLUSTER BY (a)",
                only(generator.generateSql(statement, database, null)));

        // both lists empty -> SQL ends after "CLUSTER BY"
        statement.setColumns(new ArrayList<>());
        statement.setClusterBy(new ArrayList<>());
        assertEquals("ALTER TABLE main.schema.my_table CLUSTER BY",
                only(generator.generateSql(statement, database, null)));
    }
}
