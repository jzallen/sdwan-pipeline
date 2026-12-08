package exercise.incidents;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

class ArchitectureTest {

    private static final JavaClasses CLASSES = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages("exercise.incidents");

    @Test
    @DisplayName("The domain depends on no framework, wire format or adapter")
    void domainPackage_AnyClass_DependsOnNoFrameworkOrAdapter() {
        noClasses().that().resideInAPackage("..incidents.domain..")
                .should().dependOnClassesThat().resideInAnyPackage(
                        "org.apache.flink..", "org.apache.kafka..", "com.fasterxml..", "org.slf4j..",
                        "..incidents.adapters..")
                .check(CLASSES);
    }
}
