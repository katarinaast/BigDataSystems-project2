package bigdata.deserializers;

import bigdata.classes.CrimeAgg;
import com.google.gson.Gson;
import org.apache.flink.api.common.serialization.SerializationSchema;

import java.nio.charset.StandardCharsets;

public class CrimeAggSerializer implements SerializationSchema<CrimeAgg> {
    private static final long serialVersionUID = 1L;
    private transient Gson gson;

    @Override
    public byte[] serialize(CrimeAgg element) {
        if (gson == null) gson = new Gson();
        return gson.toJson(element).getBytes(StandardCharsets.UTF_8);
    }
}
