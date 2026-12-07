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
 * Lets Flink serialize a {@link Reading} in keyed state and across a
 * {@code keyBy}. Without it Flink hands {@code List<Link>} to Kryo, which can't
 * serialize Java records.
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
