package liquibase.ext.databricks.diff.output.changelog;

import liquibase.change.Change;
import liquibase.database.Database;
import liquibase.diff.Difference;
import liquibase.diff.ObjectDifferences;
import liquibase.diff.output.DiffOutputControl;
import liquibase.diff.output.changelog.ChangeGeneratorChain;
import liquibase.diff.output.changelog.core.ChangedTableChangeGenerator;
import liquibase.ext.databricks.change.AbstractAlterPropertiesChangeDatabricks;
import liquibase.ext.databricks.change.alterCluster.AlterClusterChangeDatabricks;
import liquibase.ext.databricks.change.alterCluster.ColumnConfig;
import liquibase.ext.databricks.change.alterCluster.NoneConfig;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.structure.DatabaseObject;
import liquibase.structure.core.Table;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static liquibase.ext.databricks.diff.output.changelog.ChangedTblPropertiesUtil.getAlterTablePropertiesChangeDatabricks;

/**
 * Custom diff change generator for Databricks
 */
public class ChangedTableChangeGeneratorDatabricks extends ChangedTableChangeGenerator {

    @Override
    public int getPriority(Class<? extends DatabaseObject> objectType, Database database) {
        if (database instanceof DatabricksDatabase && super.getPriority(objectType, database) > PRIORITY_NONE) {
            return PRIORITY_DATABASE;
        }
        return PRIORITY_NONE;
    }

    @Override
    public Change[] fixChanged(DatabaseObject changedObject, ObjectDifferences differences, DiffOutputControl control, Database referenceDatabase, Database comparisonDatabase, ChangeGeneratorChain chain) {
        Change[] changes = super.fixChanged(changedObject, differences, control, referenceDatabase, comparisonDatabase, chain);
        for (Difference difference : differences.getDifferences()) {
            if (difference.getField().equals("tblProperties")) {
                AbstractAlterPropertiesChangeDatabricks[] change = getAlterTablePropertiesChangeDatabricks((Table) changedObject, control, difference);

                changes = concat(changes, change);
            }
            if (difference.getField().equals("clusteringColumns")) {
                AlterClusterChangeDatabricks[] change = getAlterClusterChangeDatabricks((Table) changedObject, control, difference);
                changes = concat(changes, change);
            }
        }
        return changes;
    }

    private static Change[] concat(Change[] left, Change[] right) {
        int leftLength = left == null ? 0 : left.length;
        int rightLength = right == null ? 0 : right.length;
        if (leftLength == 0 && rightLength == 0) {
            return new Change[0];
        }
        Change[] result = new Change[leftLength + rightLength];
        if (leftLength > 0) {
            System.arraycopy(left, 0, result, 0, leftLength);
        }
        if (rightLength > 0) {
            System.arraycopy(right, 0, result, leftLength, rightLength);
        }
        return result;
    }

    private AlterClusterChangeDatabricks[] getAlterClusterChangeDatabricks(Table changedObject, DiffOutputControl control, Difference difference) {
        AlterClusterChangeDatabricks[] changes = new AlterClusterChangeDatabricks[0];
        List<String> referencedValues = difference.getReferenceValue() == null ? null :
                Arrays.asList(((String)difference.getReferenceValue()).split(","));
        List<String> comparedValues = difference.getComparedValue() == null ? null :
                Arrays.asList(((String)difference.getComparedValue()).split(","));
        if(!Objects.equals(referencedValues, comparedValues)) {
            AlterClusterChangeDatabricks change = new AlterClusterChangeDatabricks();
            change.setTableName(changedObject.getName());
            if (control.getIncludeCatalog()) {
                change.setCatalogName(changedObject.getSchema().getCatalogName());
            }
            if (control.getIncludeSchema()) {
                change.setSchemaName(changedObject.getSchema().getName());
            }
            if (referencedValues == null) {
                NoneConfig noneConfig = new NoneConfig();
                noneConfig.setNone("true");
                change.setClusterBy(Collections.singletonList(noneConfig));
            } else {
                List<ColumnConfig> columnConfigList = referencedValues.stream().map(colName -> {
                    ColumnConfig columnConfig = new ColumnConfig();
                    columnConfig.setName(colName);
                    return columnConfig;
                }).collect(Collectors.toList());
                change.setColumns(columnConfigList);
            }
            changes = new AlterClusterChangeDatabricks[]{change};
        }

        return changes;
    }

}
