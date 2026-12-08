package exercise.incidents.adapters.flink;

import exercise.incidents.domain.Check;
import exercise.incidents.domain.Incident;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * The Flink type information for every type that crosses a stream edge or sits
 * in state. Kept here so the domain needs no Flink annotations. With generic
 * types disabled, a type Flink can't describe fails at startup instead of
 * falling back to Kryo, which can't serialize records.
 */
public final class FlinkTypes {

    public static final TypeInformation<Check> CHECK = TypeInformation.of(Check.class);
    public static final TypeInformation<Incident> INCIDENT = TypeInformation.of(Incident.class);
    public static final TypeInformation<StoredKeyState> STORED_KEY_STATE = TypeInformation.of(StoredKeyState.class);

    private FlinkTypes() {
    }
}
