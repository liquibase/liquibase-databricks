package liquibase.ext.databricks.diff.output.changelog;

import liquibase.change.AddColumnConfig;
import liquibase.change.ConstraintsConfig;
import liquibase.change.core.AddColumnChange;
import liquibase.change.core.AddNotNullConstraintChange;
import liquibase.diff.output.DiffOutputControl;
import liquibase.structure.core.Column;
import liquibase.structure.core.Table;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Regression test for losing the NOT NULL constraint name while splitting an
 * {@link AddColumnChange} into an {@link AddNotNullConstraintChange}.
 */
class MissingColumnNotNullConstraintRegressionTest {

    @Test
    void notNullConstraintNameIsCarriedIntoTheGeneratedChange() throws Exception {
        Column column = new Column("amount");
        column.setRelation(new Table("cat", "sch", "my_table"));

        ConstraintsConfig constraints = new ConstraintsConfig();
        constraints.setNullable(false);
        constraints.setNotNullConstraintName("nn_amount");
        AddColumnConfig columnConfig = new AddColumnConfig();
        columnConfig.setName("amount");
        columnConfig.setType("INT");
        columnConfig.setConstraints(constraints);

        AddColumnChange addColumnChange = new AddColumnChange();
        addColumnChange.setCatalogName("cat");
        addColumnChange.setSchemaName("sch");
        addColumnChange.setTableName("my_table");
        addColumnChange.addColumn(columnConfig);

        Method handleNotNull = MissingColumnChangeGeneratorDatabricks.class.getDeclaredMethod(
                "handleNotNull", Column.class, DiffOutputControl.class, AddColumnChange.class);
        handleNotNull.setAccessible(true);

        AddNotNullConstraintChange result = (AddNotNullConstraintChange) handleNotNull.invoke(
                new MissingColumnChangeGeneratorDatabricks(), column,
                new DiffOutputControl(false, false, false, null), addColumnChange);

        assertEquals("nn_amount", result.getConstraintName());
        assertEquals("amount", result.getColumnName());
    }
}
