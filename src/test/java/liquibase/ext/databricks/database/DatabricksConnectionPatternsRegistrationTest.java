package liquibase.ext.databricks.database;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Verifies that the constructor actually registers all four Databricks credential patterns.
 * PIT otherwise reports each removed {@code addJdbcObfuscatePatterns} call as a survivor when
 * the generic password masking happens to hide the difference.
 */
class DatabricksConnectionPatternsRegistrationTest {

    @Test
    void constructorRegistersAllFourObfuscationPatterns() {
        assertEquals(4, new DatabricksConnectionPatterns().getJdbcObfuscatePatterns().size());
    }
}
