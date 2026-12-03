package liquibase.ext.databricks.diff.output.changelog;

import liquibase.diff.Difference;
import liquibase.diff.output.DiffOutputControl;
import liquibase.exception.UnexpectedLiquibaseException;
import liquibase.ext.databricks.change.AbstractAlterPropertiesChangeDatabricks;
import liquibase.ext.databricks.change.alterTableProperties.AlterTablePropertiesChangeDatabricks;
import liquibase.ext.databricks.change.alterTableProperties.SetExtendedTableProperties;
import liquibase.ext.databricks.change.alterTableProperties.UnsetExtendedTableProperties;
import liquibase.ext.databricks.change.alterViewProperties.AlterViewPropertiesChangeDatabricks;
import liquibase.structure.AbstractDatabaseObject;
import liquibase.structure.core.Table;
import liquibase.structure.core.View;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Utility class for changed table properties diff
 */
public class ChangedTblPropertiesUtil {


    private static final String SPLIT_ON_COMMAS = ",(?=(?:[^\"]*\"[^\"]*\")*[^\"$])";
    private static final String SPLIT_ON_EQUALS = "=(?=(?:[^\"]*\"[^\"]*\")*[^\"$])";
    private static final Set<String> ALLOWED_DELTA_PROPERTIES = Stream.of(
            "delta.columnMapping.mode",
            "delta.enableDeletionVectors",
            "delta.feature.allowColumnDefaults",
            "delta.logRetentionDuration",
            "delta.deletedFileRetentionDuration",
            "delta.targetFileSize",
            "delta.enableChangeDataFeed"
    ).collect(Collectors.toSet());

    private ChangedTblPropertiesUtil() {
    }

    /**
     * Get the AlterViewPropertiesChangeDatabricks changes
     */
    static AbstractAlterPropertiesChangeDatabricks[] getAlterViewPropertiesChangeDatabricks(View changedObject, DiffOutputControl control, Difference difference) {
        AbstractAlterPropertiesChangeDatabricks[] change = getAbstractTablePropertiesChangeDatabricks(changedObject, control, difference, AlterViewPropertiesChangeDatabricks.class);
        Stream.of(change).forEach(c -> ((AlterViewPropertiesChangeDatabricks)c).setViewName(changedObject.getName()));
        return change;
    }

    /**
     * Get the AlterTablePropertiesChangeDatabricks changes
     */
    static AbstractAlterPropertiesChangeDatabricks[] getAlterTablePropertiesChangeDatabricks(Table changedObject, DiffOutputControl control, Difference difference) {
        AbstractAlterPropertiesChangeDatabricks[] change = getAbstractTablePropertiesChangeDatabricks(changedObject, control, difference, AlterTablePropertiesChangeDatabricks.class);
        Stream.of(change).forEach(c -> ((AlterTablePropertiesChangeDatabricks)c).setTableName(changedObject.getName()));
        return change;
    }

    static AbstractAlterPropertiesChangeDatabricks[] getAbstractTablePropertiesChangeDatabricks(AbstractDatabaseObject changedObject, DiffOutputControl control, Difference difference, Class<? extends AbstractAlterPropertiesChangeDatabricks> clazz) {
        AbstractAlterPropertiesChangeDatabricks[] changes = new AbstractAlterPropertiesChangeDatabricks[0];
        Map<String, String> referencedValuesMap = convertToMapExcludingDeltaParameters(difference.getReferenceValue());
        Map<String, String> comparedValuesMap = convertToMapExcludingDeltaParameters(difference.getComparedValue());

        Map<String, String> addPropertiesMap = new HashMap<>();
        //first we add the missing or changed properties
        referencedValuesMap.forEach((key, value) -> {
            if (!comparedValuesMap.containsKey(key) || !comparedValuesMap.get(key).equals(value)) {
                addPropertiesMap.put(key, value);
            }
        });

        //then we remove the properties that are not in the reference
        Map<String, String> removePropertiesMap = comparedValuesMap.entrySet().stream()
                .filter(entry -> !referencedValuesMap.containsKey(entry.getKey()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));

        if (!addPropertiesMap.isEmpty()) {
            SetExtendedTableProperties setExtendedTableProperties = new SetExtendedTableProperties();
            setExtendedTableProperties.setTblProperties(addPropertiesMap.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).collect(Collectors.joining(",")));
            AbstractAlterPropertiesChangeDatabricks change = getAbstractAlterPropertiesChangeDatabricks(changedObject, control, clazz);
            change.setSetExtendedTableProperties(setExtendedTableProperties);
            changes = new AbstractAlterPropertiesChangeDatabricks[]{change};
        }

        if (!removePropertiesMap.isEmpty()) {
            UnsetExtendedTableProperties unsetExtendedTableProperties = new UnsetExtendedTableProperties();
            unsetExtendedTableProperties.setTblProperties(String.join(",", removePropertiesMap.keySet()));
            AbstractAlterPropertiesChangeDatabricks change = getAbstractAlterPropertiesChangeDatabricks(changedObject, control, clazz);
            change.setUnsetExtendedTableProperties(unsetExtendedTableProperties);
            if (changes.length == 0) {
                changes = new AbstractAlterPropertiesChangeDatabricks[]{change};
            } else {
                changes = Arrays.copyOf(changes, changes.length + 1);
                changes[changes.length - 1] = change;
            }
        }

        return changes;
    }

    /**
     * Convert the reference value to a map excluding delta parameters
     */
    private static List<String> splitOutsideQuotes(String input, char delimiter) {
        List<String> parts = new ArrayList<>();
        if (input == null || input.isEmpty()) {
            return parts;
        }
        StringBuilder current = new StringBuilder();
        boolean inSingle = false;
        boolean inDouble = false;
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            if (ch == '\\' && i + 1 < input.length()) {
                current.append(ch).append(input.charAt(++i));
                continue;
            }
            if (ch == '\'' && !inDouble) {
                inSingle = !inSingle;
                current.append(ch);
            } else if (ch == '"' && !inSingle) {
                inDouble = !inDouble;
                current.append(ch);
            } else if (ch == delimiter && !inSingle && !inDouble) {
                parts.add(current.toString());
                current.setLength(0);
            } else {
                current.append(ch);
            }
        }
        parts.add(current.toString());
        return parts;
    }

    private static String[] splitFirstOutsideQuotes(String input, char delimiter) {
        boolean inSingle = false;
        boolean inDouble = false;
        for (int i = 0; i < input.length(); i++) {
            char ch = input.charAt(i);
            if (ch == '\\' && i + 1 < input.length()) {
                i++;
                continue;
            }
            if (ch == '\'' && !inDouble) {
                inSingle = !inSingle;
            } else if (ch == '"' && !inSingle) {
                inDouble = !inDouble;
            } else if (ch == delimiter && !inSingle && !inDouble) {
                return new String[]{input.substring(0, i).trim(), input.substring(i + 1).trim()};
            }
        }
        return new String[0];
    }

    private static Map<String, String> convertToMapExcludingDeltaParameters(Object referenceValueObject) {
        String referenceValue = referenceValueObject == null ? "" : referenceValueObject.toString();
        return splitOutsideQuotes(referenceValue, ',').stream()
                .map(s -> splitFirstOutsideQuotes(s, '='))
                .filter(a -> a.length == 2)
                .filter(a -> {
                    String propertyName = a[0].replace("'", "");
                    return !propertyName.startsWith("delta.") || ALLOWED_DELTA_PROPERTIES.contains(propertyName);
                })
                .collect(Collectors.toMap(a -> a[0], a -> a[1], (existing, replacement) -> replacement));
    }

    /**
     * Get the extended properties excluding delta parameters
     */
    public static String getFilteredTblProperties(String tblProperties) {
        Map<String, String> properties = convertToMapExcludingDeltaParameters(tblProperties);
        return properties.entrySet().stream().map(e -> e.getKey() + "=" + e.getValue()).collect(Collectors.joining(","));
    }

    private static AbstractAlterPropertiesChangeDatabricks getAbstractAlterPropertiesChangeDatabricks(AbstractDatabaseObject changedObject, DiffOutputControl control, Class<? extends AbstractAlterPropertiesChangeDatabricks> clazz) {
        AbstractAlterPropertiesChangeDatabricks change;
        try {
            change = clazz.getDeclaredConstructor().newInstance();
        } catch (Exception e) {
            throw new UnexpectedLiquibaseException("Reflection error", e);
        }
        if (control.getIncludeCatalog()) {
            change.setCatalogName(changedObject.getSchema().getCatalogName());
        }

        if (control.getIncludeSchema()) {
            change.setSchemaName(changedObject.getSchema().getName());
        }
        return change;
    }
}
