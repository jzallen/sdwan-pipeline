package exercise.model;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Instant;
import java.util.List;
import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.junit.jupiter.api.Test;

class ReadingFlinkSerializationTest {

    @Test
    void readingWithLinksSurvivesFlinksSerializer() throws Exception {
        Reading reading = new Reading(
                "SIM-1-00016",
                Instant.parse("2026-09-01T00:10:00Z"),
                EdgeState.CONNECTED,
                null,
                DeviceStatus.HEALTHY,
                List.of(
                        new Link("GE1", "DISCONNECTED", Instant.parse("2026-09-01T00:00:00Z"), LinkStatus.FAILED),
                        new Link("GE2", "STABLE", null, LinkStatus.HEALTHY)),
                "{\"companyId\":\"C-NORTH\"}");
        TypeSerializer<Reading> serializer =
                TypeInformation.of(Reading.class).createSerializer(new ExecutionConfig());
        DataOutputSerializer out = new DataOutputSerializer(256);

        serializer.serialize(reading, out);

        assertEquals(reading, serializer.deserialize(new DataInputDeserializer(out.getCopyOfBuffer())));
    }
}
