package bigdata.deserializers;

import bigdata.classes.CrimeEvent;
import com.google.gson.Gson;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

public class CrimeEventDeserializer implements DeserializationSchema<CrimeEvent> {

    private static final long serialVersionUID = 1L;
    private transient Gson gson;

    @Override
    public CrimeEvent deserialize(byte[] message) throws IOException {
        if (gson == null) gson = new Gson();
        String json = new String(message, StandardCharsets.UTF_8);
        return gson.fromJson(json, CrimeEvent.class);
    }

    @Override
    public boolean isEndOfStream(CrimeEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<CrimeEvent> getProducedType() {
        return TypeInformation.of(CrimeEvent.class);
    }
}
