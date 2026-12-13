package liquibase.ext.databricks.datatype;

import liquibase.database.Database;
import liquibase.database.core.H2Database;
import liquibase.database.core.PostgresDatabase;
import liquibase.datatype.DatabaseDataType;
import liquibase.datatype.LiquibaseDataType;
import liquibase.datatype.core.BigIntType;
import liquibase.datatype.core.BlobType;
import liquibase.datatype.core.BooleanType;
import liquibase.datatype.core.DateTimeType;
import liquibase.datatype.core.DoubleType;
import liquibase.datatype.core.FloatType;
import liquibase.datatype.core.IntType;
import liquibase.datatype.core.SmallIntType;
import liquibase.datatype.core.TinyIntType;
import liquibase.datatype.core.VarcharType;
import liquibase.ext.databricks.database.DatabricksDatabase;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Covers every non-timestamp Databricks data type: Databricks support, the documented Databricks
 * type name, fallback to the parent Liquibase type for other databases and the extra
 * parameters/autoIncrement state of Boolean/Double/Float/Integer/Bigint.
 */
class SimpleDatatypesDatabricksTest {

    private DatabricksDatabase database;
    private H2Database h2;
    private PostgresDatabase postgres;

    @BeforeEach
    void setUp() {
        database = new DatabricksDatabase();
        h2 = new H2Database();
        postgres = new PostgresDatabase();
    }

    @Test
    void allSimpleDatatypesAreSupportedOnDatabricksAndMapToDocumentedTypes() {
        assertDatatype(new BigintDatatypeDatabricks(), new BigIntType(), "BIGINT");
        assertDatatype(new BinaryDataTypeDatabricks(), new BlobType(), "BINARY");
        assertDatatype(new BooleanDatatypeDatabricks(), new BooleanType(), "BOOLEAN");
        assertDatatype(new DatetimeDatatypeDatabricks(), new DateTimeType(), "TIMESTAMP");
        assertDatatype(new DoubleDatatypeDatabricks(), new DoubleType(), "DOUBLE");
        assertDatatype(new FloatDatatypeDatabricks(), new FloatType(), "FLOAT");
        assertDatatype(new IntegerDatatypeDatabricks(), new IntType(), "INT");
        assertDatatype(new SmallintDatatypeDatabricks(), new SmallIntType(), "SMALLINT");
        // VarcharType's fallback uses the DataTypeInfo name, so the subclass returns STRING
        // instead of the parent's VARCHAR; this is the actual inherited behaviour.
        assertDatatype(new StringDatatypeDatabricks(), new VarcharType(), "STRING", "STRING", "STRING");
        assertDatatype(new TinyintDatatypeDatabricks(), new TinyIntType(), "TINYINT");
    }

    @Test
    void booleanIgnoresParametersOnDatabricksBecauseSetTypeOverridesThem() {
        BooleanDatatypeDatabricks type = new BooleanDatatypeDatabricks();
        type.addParameter(1);

        DatabaseDataType result = type.toDatabaseDataType(database);

        assertEquals(1, type.getParameters().length);
        assertEquals("BOOLEAN", result.toString());
        assertEquals("BOOLEAN", result.getType());
    }

    @Test
    void doubleIgnoresParametersOnDatabricksBecauseSetTypeOverridesThem() {
        DoubleDatatypeDatabricks type = new DoubleDatatypeDatabricks();
        type.addParameter(2);
        type.addParameter(3);

        DatabaseDataType result = type.toDatabaseDataType(database);

        assertEquals(2, type.getParameters().length);
        assertEquals("DOUBLE", result.toString());
        assertEquals("DOUBLE", result.getType());
    }

    @Test
    void floatIgnoresParametersOnDatabricksBecauseSetTypeOverridesThem() {
        FloatDatatypeDatabricks type = new FloatDatatypeDatabricks();
        type.addParameter(1);

        DatabaseDataType result = type.toDatabaseDataType(database);

        assertEquals(1, type.getParameters().length);
        assertEquals("FLOAT", result.toString());
        assertEquals("FLOAT", result.getType());
    }

    @Test
    void integerIgnoresParametersOnDatabricksBecauseSetTypeOverridesThem() {
        IntegerDatatypeDatabricks type = new IntegerDatatypeDatabricks();
        type.addParameter(2);

        DatabaseDataType result = type.toDatabaseDataType(database);

        assertEquals(1, type.getParameters().length);
        assertEquals("INT", result.toString());
        assertEquals("INT", result.getType());
    }

    @Test
    void bigintAutoIncrementGetterAndSetterRoundTrip() {
        BigintDatatypeDatabricks type = new BigintDatatypeDatabricks();

        assertFalse(type.isAutoIncrement());
        type.setAutoIncrement(true);
        assertTrue(type.isAutoIncrement());
        type.setAutoIncrement(false);
        assertFalse(type.isAutoIncrement());
    }

    @Test
    void integerAutoIncrementGetterAndSetterRoundTrip() {
        IntegerDatatypeDatabricks type = new IntegerDatatypeDatabricks();

        assertFalse(type.isAutoIncrement());
        type.setAutoIncrement(true);
        assertTrue(type.isAutoIncrement());
        type.setAutoIncrement(false);
        assertFalse(type.isAutoIncrement());
    }

    private void assertDatatype(LiquibaseDataType databricksType,
                                LiquibaseDataType parentType,
                                String expectedDatabricksType) {
        assertDatatype(databricksType, parentType, expectedDatabricksType, null, null);
    }

    private void assertDatatype(LiquibaseDataType databricksType,
                                LiquibaseDataType parentType,
                                String expectedDatabricksType,
                                String expectedH2Fallback,
                                String expectedPostgresFallback) {
        String name = databricksType.getClass().getSimpleName();

        assertTrue(databricksType.supports(database), name + " should support Databricks");
        assertFalse(databricksType.supports(h2), name + " should not support H2");
        assertFalse(databricksType.supports(postgres), name + " should not support Postgres");

        assertEquals(expectedDatabricksType,
                databricksType.toDatabaseDataType(database).toString(),
                name + " Databricks type");

        // Non-Databricks databases must fall back to the Liquibase core implementation.
        String expectedH2 = expectedH2Fallback != null
                ? expectedH2Fallback : parentType.toDatabaseDataType(h2).toString();
        String expectedPostgres = expectedPostgresFallback != null
                ? expectedPostgresFallback : parentType.toDatabaseDataType(postgres).toString();
        assertEquals(expectedH2,
                databricksType.toDatabaseDataType(h2).toString(),
                name + " H2 fallback");
        assertEquals(expectedPostgres,
                databricksType.toDatabaseDataType(postgres).toString(),
                name + " Postgres fallback");
    }
}
