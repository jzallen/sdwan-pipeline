package exercise.incident;

import static exercise.incident.Readings.at;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.typeutils.MapTypeInfo;
import org.apache.flink.api.java.typeutils.PojoField;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

/**
 * What the job keeps between readings has to survive Flink's own serializer:
 * one {@link DeviceState} in {@code ValueState} and one {@link Hold} per
 * interface in {@code MapState}.
 *
 * <p>Flink is a test-only dependency of {@code exercise.incident}, so the type
 * information is built here from the records' fields rather than declared on
 * them. Kryo cannot serialize Java records, so each record needs a
 * {@link PojoTypeInfo}, as {@code ReadingTypeInfoFactory} does for a reading.
 */
class IncidentStateFlinkSerializationTest {

    @Test
    void aPendingHoldSurvivesFlinksSerializer() throws Exception {
        Hold pending = new Hold(Phase.PENDING, at("10:00"), at("10:05"));

        assertEquals(pending, roundTrip(pending, holdType()));
    }

    @Test
    void anOpenHoldSurvivesFlinksSerializer() throws Exception {
        Hold open = new Hold(Phase.OPEN, at("09:50"), at("10:00"));

        assertEquals(open, roundTrip(open, holdType()));
    }

    @Test
    void aDeviceOnHoldSurvivesFlinksSerializer() throws Exception {
        DeviceState onHold = new DeviceState(
                "EDGE-1", at("10:12"),
                "{\"companyName\":\"Northwind Clinics\",\"siteId\":\"SITE-1001\"}",
                new Hold(Phase.OPEN, at("10:00"), at("10:05")), at("10:02"));

        assertEquals(onHold, roundTrip(onHold, deviceStateType()));
    }

    @Test
    void aHealthyDeviceWithNoHoldSurvivesFlinksSerializer() throws Exception {
        DeviceState healthy = new DeviceState("EDGE-1", at("10:12"), null, null, at("10:02"));

        assertEquals(healthy, roundTrip(healthy, deviceStateType()));
    }

    @Test
    void deserializingAnEdgeStateGoesThroughItsOwnConstructor() throws Exception {
        IncidentState before = new IncidentState(
                new DeviceState(
                        "EDGE-1", at("10:12"), null,
                        new Hold(Phase.OPEN, at("10:00"), at("10:05")), at("10:02")),
                Map.of("GE1", new Hold(Phase.PENDING, at("10:00"), at("10:10"))));

        IncidentState after = roundTrip(before, incidentStateType());

        assertEquals(before, after);
        assertThrows(
                UnsupportedOperationException.class,
                () -> after.links().put("GE9", new Hold(Phase.PENDING, at("10:00"), at("10:10"))));
    }

    private static TypeInformation<Hold> holdType() {
        return pojoType(Hold.class, Map.of());
    }

    private static TypeInformation<DeviceState> deviceStateType() {
        return pojoType(DeviceState.class, Map.of("hold", holdType()));
    }

    private static TypeInformation<IncidentState> incidentStateType() {
        return pojoType(
                IncidentState.class,
                Map.of(
                        "device", deviceStateType(),
                        "links", new MapTypeInfo<>(BasicTypeInfo.STRING_TYPE_INFO, holdType())));
    }

    /**
     * The type information for one record, taking the given information for the
     * named fields and extracting the rest.
     */
    private static <T> TypeInformation<T> pojoType(
            Class<T> record, Map<String, TypeInformation<?>> given) {
        List<PojoField> fields = new ArrayList<>();
        for (Field field : record.getDeclaredFields()) {
            if (Modifier.isStatic(field.getModifiers())) {
                continue;
            }
            TypeInformation<?> info = given.containsKey(field.getName())
                    ? given.get(field.getName())
                    : TypeExtractor.createTypeInfo(field.getGenericType());
            fields.add(new PojoField(field, info));
        }
        return new PojoTypeInfo<>(record, fields);
    }

    private static <T> T roundTrip(T value, TypeInformation<T> type) throws Exception {
        TypeSerializer<T> serializer = type.createSerializer(new ExecutionConfig());
        DataOutputSerializer out = new DataOutputSerializer(256);

        serializer.serialize(value, out);

        return serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
    }
}
