package exercise.model;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeInfoFactory;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.ListTypeInfo;
import org.apache.flink.api.java.typeutils.PojoField;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.TypeExtractor;

/**
 * Tells Flink how to serialize a {@link Reading} in keyed state and across a
 * {@code keyBy}.
 *
 * <p>Flink reads a record as a POJO, but it sees {@code links} only as a
 * {@code java.util.List} and falls back to Kryo for it, which cannot serialize
 * Java records such as {@link Link}. This factory declares {@code links} as a
 * list of {@link Link} POJOs and leaves every other field to Flink's own type
 * extraction.
 */
public final class ReadingTypeInfoFactory extends TypeInfoFactory<Reading> {

    @Override
    public TypeInformation<Reading> createTypeInfo(
            Type type, Map<String, TypeInformation<?>> genericParameters) {
        List<PojoField> fields = new ArrayList<>();
        for (Field field : Reading.class.getDeclaredFields()) {
            if (Modifier.isStatic(field.getModifiers())) {
                continue;
            }
            TypeInformation<?> info = field.getName().equals("links")
                    ? new ListTypeInfo<>(Link.class)
                    : TypeExtractor.createTypeInfo(field.getGenericType());
            fields.add(new PojoField(field, info));
        }
        return new PojoTypeInfo<>(Reading.class, fields);
    }
}
