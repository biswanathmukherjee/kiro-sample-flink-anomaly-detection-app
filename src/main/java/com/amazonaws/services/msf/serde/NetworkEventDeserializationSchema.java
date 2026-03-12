package com.amazonaws.services.msf.serde;

import com.amazonaws.services.msf.model.NetworkEvent;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

public class NetworkEventDeserializationSchema implements DeserializationSchema<NetworkEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(NetworkEventDeserializationSchema.class);

    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        objectMapper = new ObjectMapper();
        objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Override
    public NetworkEvent deserialize(byte[] message) throws IOException {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
            objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
        }
        try {
            return objectMapper.readValue(message, NetworkEvent.class);
        } catch (Exception e) {
            LOG.error("Failed to deserialize: {}", new String(message), e);
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(NetworkEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<NetworkEvent> getProducedType() {
        return TypeInformation.of(NetworkEvent.class);
    }
}
