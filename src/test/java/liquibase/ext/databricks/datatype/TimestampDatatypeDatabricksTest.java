package liquibase.ext.databricks.datatype;

import liquibase.Scope;
import liquibase.database.Database;
import liquibase.database.core.H2Database;
import liquibase.database.core.HsqlDatabase;
import liquibase.database.core.MSSQLDatabase;
import liquibase.database.core.MySQLDatabase;
import liquibase.database.core.OracleDatabase;
import liquibase.database.core.PostgresDatabase;
import liquibase.database.core.SybaseASADatabase;
import liquibase.exception.DatabaseIncapableOfOperation;
import liquibase.ext.databricks.RecordingLogService;
import liquibase.ext.databricks.database.DatabricksDatabase;
import liquibase.util.grammar.ParseException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Branch-coverage tests for {@link TimestampDatatypeDatabricks#toDatabaseDataType(Database)} and
 * {@link TimestampDatatypeDatabricks#supports(Database)}.
 *
 * <p>All expected values below were verified by running the current implementation (liquibase-core 5.0.4,
 * liquibase-databricks 5.0.4-SNAPSHOT). The assertions therefore document the actual behavior, including
 * the quirks called out in individual tests.</p>
 *
 * <p>No database connection is required: all database objects are constructed directly, so
 * {@code getMaxFractionalDigitsForTimestamp()} uses the no-connection default (9 for most databases,
 * 6 for PostgreSQL and Sybase Anywhere).</p>
 *
 * <p>Note: liquibase-core 5.0.4's {@link liquibase.datatype.LiquibaseDataType} has no
 * {@code setRawDefinition(String)} method; the raw definition is populated through the public
 * {@code finishInitialization(String)} method, which writes the exact same field.</p>
 */
class TimestampDatatypeDatabricksTest {

    private static final String TZ_RAW_DEFINITION = "java.sql.Types.TIMESTAMP_WITH_TIMEZONE";

    /**
     * Creates a datatype instance. {@code rawDefinition} and {@code additionalInformation} are only set when
     * non-null, because passing null to {@code setAdditionalInformation} and passing no raw definition are
     * themselves distinct situations we need to exercise.
     */
    private static TimestampDatatypeDatabricks timestampDatatype(
            String rawDefinition, String additionalInformation, Object... parameters) {
        TimestampDatatypeDatabricks datatype = new TimestampDatatypeDatabricks();
        if (rawDefinition != null) {
            datatype.finishInitialization(rawDefinition);
        }
        if (additionalInformation != null) {
            datatype.setAdditionalInformation(additionalInformation);
        }
        for (Object parameter : parameters) {
            datatype.addParameter(parameter);
        }
        return datatype;
    }

    private static String toSql(TimestampDatatypeDatabricks datatype, Database database) {
        return datatype.toDatabaseDataType(database).toSql();
    }

    // ---------------------------------------------------------------------------------------------
    // supports(Database)
    // ---------------------------------------------------------------------------------------------

    @Test
    void supportsReturnsTrueOnlyForDatabricksDatabase() {
        TimestampDatatypeDatabricks datatype = new TimestampDatatypeDatabricks();

        assertTrue(datatype.supports(new DatabricksDatabase()));

        assertFalse(datatype.supports(new PostgresDatabase()));
        assertFalse(datatype.supports(new OracleDatabase()));
        assertFalse(datatype.supports(new H2Database()));
        assertFalse(datatype.supports(new HsqlDatabase()));
        assertFalse(datatype.supports(new SybaseASADatabase()));
        assertFalse(datatype.supports(new MySQLDatabase()));
        assertFalse(datatype.supports(new MSSQLDatabase()));
        assertFalse(datatype.supports(null));
    }

    // ---------------------------------------------------------------------------------------------
    // Fall-through to super for Databricks (plain definitions, no additional information)
    // ---------------------------------------------------------------------------------------------

    @Test
    void databricksNoRawDefinitionFallsThroughToSuperAndReturnsLowercaseTimestamp() {
        // Databricks is not handled by any special branch, so super (DateTimeType) returns getName() = "timestamp".
        assertEquals("timestamp", toSql(timestampDatatype(null, null), new DatabricksDatabase()));
    }

    @Test
    void databricksPlainTimestampDefinitionFallsThroughToSuperAndReturnsLowercaseTimestamp() {
        assertEquals("timestamp", toSql(timestampDatatype("timestamp", null), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("TIMESTAMP", null), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("timestamp(6)", null), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("timestamptz", null), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("  timestamp  ", null), new DatabricksDatabase()));
    }

    @Test
    void databricksTimestampWithTimezoneRawDefinitionFallsThroughToSuper() {
        // DatabricksDatabase is not one of the databases supported by the WITH TIME ZONE branch.
        assertEquals("timestamp", toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new DatabricksDatabase()));
    }

    @Test
    void databricksLowercaseTimestampWithTimezoneRawDefinitionDoesNotMatchCaseSensitivePrefix() {
        // The prefix check is case-sensitive; this raw definition never enters the timezone branch.
        assertEquals("timestamp", toSql(
                timestampDatatype("java.sql.types.timestamp_with_timezone", null), new DatabricksDatabase()));
    }

    @Test
    void databricksAdditionalInformationIsDroppedBecauseBranchRequiresSpecificDatabases() {
        // The additional-information branch is skipped for Databricks, and super does not append the value either.
        assertEquals("timestamp", toSql(timestampDatatype("timestamp", "timezone"), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("timestamp", "TIMEZONE"), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("timestamp", "WITH TIME ZONE"), new DatabricksDatabase()));
        assertEquals("timestamp", toSql(timestampDatatype("timestamp", "foo"), new DatabricksDatabase()));
    }

    // ---------------------------------------------------------------------------------------------
    // Fractional-precision parameter handling
    // ---------------------------------------------------------------------------------------------

    @Test
    void databricksParameter6IsAcceptedAndSuperReturnsTimestampWithPrecision() {
        // Quirk: the source comment says "Do not return parameter p for Databricks", but the method falls
        // through to super, and TimestampType builds TIMESTAMP(p) for a non-special database with parameters.
        assertEquals("TIMESTAMP(6)", toSql(timestampDatatype("timestamp", null, "6"), new DatabricksDatabase()));
    }

    @Test
    void databricksParameter6AsIntegerIsAcceptedAndSuperReturnsTimestampWithPrecision() {
        assertEquals("TIMESTAMP(6)",
                toSql(timestampDatatype("timestamp", null, Integer.valueOf(6)), new DatabricksDatabase()));
    }

    @Test
    void databricksParameter9IsAcceptedAtTheMaximumOfNineFractionalDigits() {
        // DatabricksDatabase inherits the AbstractJdbcDatabase default of 9 without a connection.
        assertEquals("TIMESTAMP(9)", toSql(timestampDatatype("timestamp", null, "9"), new DatabricksDatabase()));
    }

    @Test
    void databricksParameter10AsStringThrowsDatabaseIncapableOfOperation() {
        DatabaseIncapableOfOperation exception = assertThrows(DatabaseIncapableOfOperation.class,
                () -> timestampDatatype("timestamp", null, "10").toDatabaseDataType(new DatabricksDatabase()));

        assertTrue(exception.getOperation().contains("fractional precision of 10"), exception.getOperation());
        assertTrue(exception.getReason().contains("10 fractional digits"), exception.getReason());
        assertTrue(exception.getReason().contains("databricks"), exception.getReason());
        assertTrue(exception.getReason().contains("only supports 9 digits"), exception.getReason());
    }

    @Test
    void databricksParameter10AsNumberThrowsDatabaseIncapableOfOperation() {
        // Integer.parseInt(String.valueOf(parameter)) means Number and String parameters behave identically.
        DatabaseIncapableOfOperation exception = assertThrows(DatabaseIncapableOfOperation.class,
                () -> timestampDatatype("timestamp", null, Integer.valueOf(10))
                        .toDatabaseDataType(new DatabricksDatabase()));

        assertTrue(exception.getOperation().contains("fractional precision of 10"), exception.getOperation());
        assertTrue(exception.getReason().contains("only supports 9 digits"), exception.getReason());
    }

    @Test
    void databricksNonNumericParameterThrowsRuntimeExceptionWrappingParseException() {
        // First parsing stage swallows NumberFormatException (desiredLength stays null); the second stage
        // converts it into a RuntimeException whose cause is a ParseException.
        RuntimeException exception = assertThrows(RuntimeException.class,
                () -> timestampDatatype("timestamp", null, "abc").toDatabaseDataType(new DatabricksDatabase()));

        ParseException cause = assertInstanceOf(ParseException.class, exception.getCause());
        assertTrue(cause.getMessage().contains("'abc'"), cause.getMessage());
        assertTrue(cause.getMessage().contains("does not seem to be an integer"), cause.getMessage());
    }

    @Test
    void databricksNonNumericParameterIsRejectedBeforeTimezoneRawDefinitionIsEvaluated() {
        RuntimeException exception = assertThrows(RuntimeException.class,
                () -> timestampDatatype(TZ_RAW_DEFINITION, null, "abc")
                        .toDatabaseDataType(new DatabricksDatabase()));

        assertInstanceOf(ParseException.class, exception.getCause());
    }

    @Test
    void databricksNullParameterThrowsNullPointerExceptionInSecondParsingStage() {
        // Quirk: String.valueOf(null) yields "null" (NumberFormatException is swallowed), but the second
        // stage calls getParameters()[0].toString() directly, so a null parameter ends in an NPE.
        assertThrows(NullPointerException.class,
                () -> timestampDatatype("timestamp", null, (Object) null)
                        .toDatabaseDataType(new DatabricksDatabase()));
    }

    @Test
    void databricksNegativeParameterIsNotValidatedAndIsPassedToSuper() {
        // Quirk: there is no lower-bound validation; -1 is not above the maximum and survives to super.
        assertEquals("TIMESTAMP(-1)", toSql(timestampDatatype("timestamp", null, "-1"), new DatabricksDatabase()));
    }

    @Test
    void postgresParameterAboveItsOwnMaximumThrowsDatabaseIncapableOfOperation() {
        // PostgreSQL's max is 6 (not 9), proving the check uses database.getMaxFractionalDigitsForTimestamp().
        DatabaseIncapableOfOperation exception = assertThrows(DatabaseIncapableOfOperation.class,
                () -> timestampDatatype("timestamp", null, "7").toDatabaseDataType(new PostgresDatabase()));

        assertTrue(exception.getReason().contains("PostgreSQL"), exception.getReason());
        assertTrue(exception.getReason().contains("only supports 6 digits"), exception.getReason());
    }

    /**
     * The "warning + reduced digits" branch in {@code TimestampDatatypeDatabricks} is unreachable with a normal
     * database object: the first parsing stage throws {@link DatabaseIncapableOfOperation} whenever the requested
     * precision exceeds the database maximum, so the later warning check in the second stage never sees a
     * too-large value. To execute it anyway, this database reports 10 on the first call and 9 on the second,
     * then 10 again so that the duplicate maximum check inside super (TimestampType) does not throw.
     */
    @Test
    void databricksStatefulMaxFractionalDigitsExecutesWarningAndReducedDigitsBranch() {
        SequencedMaxFractionalDigitsDatabricksDatabase database =
                new SequencedMaxFractionalDigitsDatabricksDatabase(10, 9, 10, 10);

        String sql = toSql(timestampDatatype("timestamp", null, "10"), database);

        // The branch logs the warning and does not apply its own reduced value; super then builds TIMESTAMP(10).
        assertEquals("TIMESTAMP(10)", sql);
        assertEquals(4, database.getCallCount(),
                "Expected four maximum-precision lookups: two in TimestampDatatypeDatabricks and two in TimestampType");
    }

    // ---------------------------------------------------------------------------------------------
    // Raw definition starting with java.sql.Types.TIMESTAMP_WITH_TIMEZONE
    // ---------------------------------------------------------------------------------------------

    @Test
    void warningBranchWithReducedPrecisionActuallyEmitsALogMessage() throws Exception {
        SequencedMaxFractionalDigitsDatabricksDatabase database =
                new SequencedMaxFractionalDigitsDatabricksDatabase(10, 9, 10, 10);
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs, () ->
                timestampDatatype("timestamp", null, "10").toDatabaseDataType(database));

        assertTrue(logs.contains("only supports 9 digits"), logs.getMessages().toString());
    }

    @Test
    void equalMaximumAndRequestedPrecisionDoesNotLogAWarning() throws Exception {
        SequencedMaxFractionalDigitsDatabricksDatabase database =
                new SequencedMaxFractionalDigitsDatabricksDatabase(10, 10, 10, 10);
        RecordingLogService logs = new RecordingLogService();

        Scope.child(Scope.Attr.logService, logs, () ->
                timestampDatatype("timestamp", null, "10").toDatabaseDataType(database));

        assertFalse(logs.contains("only supports"), logs.getMessages().toString());
    }

    @Test
    void timestampWithTimezoneRawDefinitionPostgresReturnsWithTimeZone() {
        assertEquals("TIMESTAMP WITH TIME ZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new PostgresDatabase()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionH2ReturnsWithTimeZone() {
        assertEquals("TIMESTAMP WITH TIME ZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new H2Database()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionSybaseAsaReturnsWithTimeZone() {
        assertEquals("TIMESTAMP WITH TIME ZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new SybaseASADatabase()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionOracleReturnsWithTimezonWithoutSpace() {
        assertEquals("TIMESTAMP WITH TIMEZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new OracleDatabase()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionHsqlTakesTheWithTimezonAdditionalPath() {
        // HsqlDatabase is in the supporting-database list but not in the "WITH TIME ZONE" inner list.
        assertEquals("TIMESTAMP WITH TIMEZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new HsqlDatabase()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionDatabricksFallsThroughToSuper() {
        assertEquals("timestamp", toSql(timestampDatatype(TZ_RAW_DEFINITION, null), new DatabricksDatabase()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionTakesPrecedenceOverAdditionalInformation() {
        assertEquals("TIMESTAMP WITH TIME ZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, "timezone"), new PostgresDatabase()));
        assertEquals("TIMESTAMP WITH TIMEZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, "timezone"), new OracleDatabase()));
    }

    @Test
    void timestampWithTimezoneRawDefinitionTakesPrecedenceOverApplyingPrecision() {
        // Parameters are validated, but the timezone branch returns before any precision is appended.
        assertEquals("TIMESTAMP WITH TIMEZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null, "6"), new OracleDatabase()));
        assertEquals("TIMESTAMP WITH TIME ZONE",
                toSql(timestampDatatype(TZ_RAW_DEFINITION, null, "6"), new H2Database()));
    }

    // ---------------------------------------------------------------------------------------------
    // Additional-information handling
    // ---------------------------------------------------------------------------------------------

    @Test
    void additionalInformationTimezonePostgresIsUppercasedAndConvertedToTimeZone() {
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "timezone"), new PostgresDatabase()));
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "TIMEZONE"), new PostgresDatabase()));
        // Quirk: the original case is lost because the replacement is always written in upper case.
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "TimeZone"), new PostgresDatabase()));
    }

    @Test
    void additionalInformationTimezoneH2IsUppercasedAndConvertedToTimeZone() {
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "timezone"), new H2Database()));
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "TimeZone"), new H2Database()));
    }

    @Test
    void additionalInformationTimezoneSybaseAsaIsUppercasedAndConvertedToTimeZone() {
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "timezone"), new SybaseASADatabase()));
    }

    @Test
    void additionalInformationTimezoneOracleIsUnchanged() {
        // Oracle is in the branch but not in the inner timezone-replacement list.
        assertEquals("TIMESTAMP timezone",
                toSql(timestampDatatype("timestamp", "timezone"), new OracleDatabase()));
        assertEquals("TIMESTAMP TIMEZONE",
                toSql(timestampDatatype("timestamp", "TIMEZONE"), new OracleDatabase()));
        assertEquals("TIMESTAMP TimeZone",
                toSql(timestampDatatype("timestamp", "TimeZone"), new OracleDatabase()));
    }

    @Test
    void additionalInformationTimezoneHsqlIsUnchanged() {
        assertEquals("TIMESTAMP timezone",
                toSql(timestampDatatype("timestamp", "timezone"), new HsqlDatabase()));
        assertEquals("TIMESTAMP TIMEZONE",
                toSql(timestampDatatype("timestamp", "TIMEZONE"), new HsqlDatabase()));
    }

    @Test
    void additionalInformationWithoutTimezoneIsPreservedVerbatim() {
        assertEquals("TIMESTAMP WITHOUT TIME ZONE",
                toSql(timestampDatatype("timestamp", "WITHOUT TIME ZONE"), new PostgresDatabase()));
        assertEquals("TIMESTAMP WITHOUT TIME ZONE",
                toSql(timestampDatatype("timestamp", "WITHOUT TIME ZONE"), new H2Database()));
        assertEquals("TIMESTAMP WITHOUT TIME ZONE",
                toSql(timestampDatatype("timestamp", "WITHOUT TIME ZONE"), new OracleDatabase()));
    }

    @Test
    void additionalInformationWithoutTimezoneContainingTheWordTimezoneIsRewritten() {
        // "WITHOUT TIMEZONE" contains "TIMEZONE", so the replacement also produces "WITHOUT TIME ZONE".
        assertEquals("TIMESTAMP WITHOUT TIME ZONE",
                toSql(timestampDatatype("timestamp", "without timezone"), new PostgresDatabase()));
    }

    @Test
    void nonTimezoneAdditionalInformationIsPreservedWithOriginalCase() {
        assertEquals("TIMESTAMP foo",
                toSql(timestampDatatype("timestamp", "foo"), new PostgresDatabase()));
        assertEquals("TIMESTAMP Foo Bar",
                toSql(timestampDatatype("timestamp", "Foo Bar"), new H2Database()));
        assertEquals("TIMESTAMP foo",
                toSql(timestampDatatype("timestamp", "foo"), new OracleDatabase()));
        assertEquals("TIMESTAMP foo",
                toSql(timestampDatatype("timestamp", "foo"), new HsqlDatabase()));
        assertEquals("TIMESTAMP foo",
                toSql(timestampDatatype("timestamp", "foo"), new SybaseASADatabase()));
    }

    @Test
    void nullAdditionalInformationH2HsqlAndSybaseEnterBranchButAddNothing() {
        // Quirk caused by operator precedence: for H2/Hsql/Sybase the branch is entered even when
        // additionalInformation is null (the `database instanceof ...` alternatives are outside the null guard).
        // DatabaseDataType.addAdditionalInformation(null) is a no-op, so the result is just TIMESTAMP.
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null), new H2Database()));
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null), new HsqlDatabase()));
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null), new SybaseASADatabase()));
    }

    @Test
    void nullAdditionalInformationPostgresAndOracleFallThroughToSuper() {
        // Unlike H2/Hsql/Sybase, PostgreSQL/Oracle need non-null additionalInformation to enter the branch.
        assertEquals("TIMESTAMP WITHOUT TIME ZONE",
                toSql(timestampDatatype("timestamp", null), new PostgresDatabase()));
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null), new OracleDatabase()));
    }

    @Test
    void nullAdditionalInformationWithParametersH2HsqlSybaseDropTheRequestedPrecision() {
        // The additional-information branch returns before super, so the accepted precision parameter is not appended.
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null, "6"), new H2Database()));
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null, "9"), new HsqlDatabase()));
        assertEquals("TIMESTAMP", toSql(timestampDatatype("timestamp", null, "6"), new SybaseASADatabase()));
    }

    @Test
    void additionalInformationWithParametersH2AppendsInformationInsteadOfPrecision() {
        assertEquals("TIMESTAMP foo", toSql(timestampDatatype("timestamp", "foo", "6"), new H2Database()));
        assertEquals("TIMESTAMP TIME ZONE",
                toSql(timestampDatatype("timestamp", "timezone", "6"), new H2Database()));
    }

    @Test
    void databricksNullAdditionalInformationFallsThroughToSuper() {
        assertEquals("timestamp", toSql(timestampDatatype("timestamp", null), new DatabricksDatabase()));
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers
    // ---------------------------------------------------------------------------------------------

    /**
     * Databricks database whose maximum fractional precision changes between calls, used only to reach the
     * otherwise unreachable second-stage warning branch.
     */
    private static final class SequencedMaxFractionalDigitsDatabricksDatabase extends DatabricksDatabase {

        private final int[] values;
        private int callCount;

        private SequencedMaxFractionalDigitsDatabricksDatabase(int... values) {
            this.values = values;
        }

        @Override
        public int getMaxFractionalDigitsForTimestamp() {
            int value = values[Math.min(callCount, values.length - 1)];
            callCount++;
            return value;
        }

        private int getCallCount() {
            return callCount;
        }
    }
}
