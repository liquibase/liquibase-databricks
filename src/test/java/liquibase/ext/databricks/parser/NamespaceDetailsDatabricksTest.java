package liquibase.ext.databricks.parser;

import liquibase.parser.LiquibaseParser;
import liquibase.parser.NamespaceDetails;
import liquibase.parser.core.xml.XMLChangeLogSAXParser;
import liquibase.serializer.LiquibaseSerializer;
import liquibase.serializer.core.xml.XMLChangeLogSerializer;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class NamespaceDetailsDatabricksTest {

    private static final String NAMESPACE = "http://www.liquibase.org/xml/ns/databricks";
    private static final String XSD = "http://www.liquibase.org/xml/ns/databricks/liquibase-databricks-latest.xsd";

    private final NamespaceDetailsDatabricks namespaceDetails = new NamespaceDetailsDatabricks();

    @Test
    void namespaceConstantsHaveExpectedValues() {
        assertEquals(NAMESPACE, NamespaceDetailsDatabricks.DATABRICKS_NAMESPACE);
        assertEquals(XSD, NamespaceDetailsDatabricks.DATABRICKS_XSD);
    }

    @Test
    void supportsXmlSerializerForDatabricksNamespaceAndSchemaUrl() {
        XMLChangeLogSerializer serializer = new XMLChangeLogSerializer();

        assertTrue(namespaceDetails.supports(serializer, NAMESPACE));
        assertTrue(namespaceDetails.supports(serializer, XSD));
    }

    @Test
    void supportsRejectsXmlSerializerForForeignNamespace() {
        XMLChangeLogSerializer serializer = new XMLChangeLogSerializer();

        assertFalse(namespaceDetails.supports(serializer, "http://www.liquibase.org/xml/ns/dbchangelog"));
        assertFalse(namespaceDetails.supports(serializer, "urn:databricks"));
    }

    @Test
    void supportsRejectsNonXmlSerializerEvenForDatabricksNamespace() {
        LiquibaseSerializer serializer = mock(LiquibaseSerializer.class);

        assertFalse(namespaceDetails.supports(serializer, NAMESPACE));
        assertFalse(namespaceDetails.supports(serializer, XSD));
    }

    @Test
    void supportsReturnsFalseForNullSerializerWithValidNamespace() {
        assertFalse(namespaceDetails.supports((LiquibaseSerializer) null, NAMESPACE));
    }

    @Test
    void supportsXmlSaxParserForDatabricksNamespaceAndSchemaUrl() {
        XMLChangeLogSAXParser parser = new XMLChangeLogSAXParser();

        assertTrue(namespaceDetails.supports(parser, NAMESPACE));
        assertTrue(namespaceDetails.supports(parser, XSD));
    }

    @Test
    void supportsRejectsXmlSaxParserForForeignNamespace() {
        XMLChangeLogSAXParser parser = new XMLChangeLogSAXParser();

        assertFalse(namespaceDetails.supports(parser, "http://www.liquibase.org/xml/ns/dbchangelog"));
    }

    @Test
    void supportsRejectsNonXmlParserEvenForDatabricksNamespace() {
        LiquibaseParser parser = mock(LiquibaseParser.class);

        assertFalse(namespaceDetails.supports(parser, NAMESPACE));
    }

    @Test
    void supportsReturnsFalseForNullParserWithValidNamespace() {
        assertFalse(namespaceDetails.supports((LiquibaseParser) null, NAMESPACE));
    }

    @Test
    void supportsThrowsNullPointerExceptionForNullNamespaceOnSerializer() {
        XMLChangeLogSerializer serializer = new XMLChangeLogSerializer();

        assertThrows(NullPointerException.class, () -> namespaceDetails.supports(serializer, null));
    }

    @Test
    void supportsThrowsNullPointerExceptionForNullNamespaceOnParser() {
        XMLChangeLogSAXParser parser = new XMLChangeLogSAXParser();

        assertThrows(NullPointerException.class, () -> namespaceDetails.supports(parser, null));
    }

    @Test
    void getShortNameAlwaysReturnsDatabricks() {
        assertEquals("databricks", namespaceDetails.getShortName(NAMESPACE));
        assertEquals("databricks", namespaceDetails.getShortName("other"));
        assertEquals("databricks", namespaceDetails.getShortName(null));
    }

    @Test
    void getSchemaUrlReturnsLatestDatabricksXsd() {
        assertEquals(XSD, namespaceDetails.getSchemaUrl(NAMESPACE));
        assertEquals(XSD, namespaceDetails.getSchemaUrl("other"));
    }

    @Test
    void getNamespacesReturnsOnlyTheDatabricksNamespace() {
        assertArrayEquals(new String[]{NAMESPACE}, namespaceDetails.getNamespaces());
    }

    @Test
    void priorityIsExtensionPriority() {
        assertEquals(NamespaceDetails.PRIORITY_EXTENSION, namespaceDetails.getPriority());
        assertEquals(5, namespaceDetails.getPriority());
    }
}
