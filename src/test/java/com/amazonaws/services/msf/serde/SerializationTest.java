package com.amazonaws.services.msf.serde;

import com.amazonaws.services.msf.model.AttackAnalysis;
import com.amazonaws.services.msf.model.NetworkEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.*;

class SerializationTest {

    private NetworkEventDeserializationSchema deserializer;
    private AttackAnalysisSerializationSchema serializer;
    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        deserializer = new NetworkEventDeserializationSchema();
        serializer = new AttackAnalysisSerializationSchema();
        objectMapper = new ObjectMapper();
    }

    @Test
    void testDeserializeValidEvent() throws IOException {
        String json = """
                {
                    "event_type": "POST",
                    "ip_src": "192.168.1.100",
                    "ip_dst": "10.0.1.50",
                    "port_src": "443",
                    "port_dst": "8080",
                    "ip_proto": "UDP",
                    "timestamp_start": 1703875200000,
                    "timestamp_end": 1703875200010,
                    "packets": 5,
                    "bytes": 128,
                    "writer_id": "writer-1",
                    "text": "sample event"
                }
                """;

        NetworkEvent event = deserializer.deserialize(json.getBytes(StandardCharsets.UTF_8));

        assertNotNull(event);
        assertEquals("POST", event.getEventType());
        assertEquals("192.168.1.100", event.getIpSrc());
        assertEquals("10.0.1.50", event.getIpDst());
        assertEquals("443", event.getPortSrc());
        assertEquals("8080", event.getPortDst());
        assertEquals("UDP", event.getIpProto());
        assertEquals(1703875200000L, event.getTimestampStart());
        assertEquals(1703875200010L, event.getTimestampEnd());
        assertEquals(5, event.getPackets());
        assertEquals(128, event.getBytes());
        assertEquals("writer-1", event.getWriterId());
        assertEquals("sample event", event.getText());
    }

    @Test
    void testDeserializeMalformedJson() throws IOException {
        byte[] malformed = "{invalid json".getBytes(StandardCharsets.UTF_8);

        NetworkEvent result = deserializer.deserialize(malformed);

        assertNull(result, "Malformed JSON should return null, not throw exception");
    }

    @Test
    void testDeserializeUnknownFields() throws IOException {
        String json = """
                {
                    "event_type": "POST",
                    "ip_src": "192.168.1.100",
                    "ip_dst": "10.0.1.50",
                    "timestamp_start": 1703875200000,
                    "timestamp_end": 1703875200010,
                    "packets": 5,
                    "bytes": 128,
                    "unknown_field": "extra_value",
                    "another_unknown": 42
                }
                """;

        NetworkEvent event = deserializer.deserialize(json.getBytes(StandardCharsets.UTF_8));

        assertNotNull(event, "Unknown fields should be ignored, not cause failure");
        assertEquals("192.168.1.100", event.getIpSrc());
        assertEquals("10.0.1.50", event.getIpDst());
        assertEquals(5, event.getPackets());
    }

    @Test
    void testSerializeAttackAnalysis() throws Exception {
        AttackAnalysis analysis = new AttackAnalysis();
        analysis.setAttackerIp("192.168.1.100");
        analysis.setTargetIp("10.0.1.50");
        analysis.setAttackStartTime(1703875200000L);
        analysis.setAttackEndTime(1703875215010L);
        analysis.setAttackDurationMs(15010L);
        analysis.setFragmentCount(15);
        analysis.setAvgFragmentSize(32.0);
        analysis.setSizeReductionPercentage(96.875);
        analysis.setSummary("Test summary");

        byte[] bytes = serializer.serialize(analysis);
        assertNotNull(bytes);
        assertTrue(bytes.length > 0);

        // Parse the JSON and verify snake_case field names
        JsonNode node = objectMapper.readTree(bytes);
        assertEquals("192.168.1.100", node.get("attacker_ip").asText());
        assertEquals("10.0.1.50", node.get("target_ip").asText());
        assertEquals(1703875200000L, node.get("attack_start_time").asLong());
        assertEquals(1703875215010L, node.get("attack_end_time").asLong());
        assertEquals(15010L, node.get("attack_duration_ms").asLong());
        assertEquals(15, node.get("fragment_count").asInt());
        assertEquals(32.0, node.get("avg_fragment_size").asDouble(), 0.001);
        assertEquals(96.875, node.get("size_reduction_percentage").asDouble(), 0.001);
        assertEquals("Test summary", node.get("summary").asText());
    }

    @Test
    void testRoundTrip() throws Exception {
        // Create an AttackAnalysis, serialize it, then verify it can be parsed back
        AttackAnalysis original = new AttackAnalysis();
        original.setAttackerIp("10.0.0.1");
        original.setTargetIp("10.0.0.2");
        original.setAttackStartTime(1000L);
        original.setAttackEndTime(2000L);
        original.setAttackDurationMs(1000L);
        original.setFragmentCount(12);
        original.setAvgFragmentSize(64.5);
        original.setSizeReductionPercentage(85.0);
        original.setSummary("Round trip test");

        byte[] serialized = serializer.serialize(original);
        AttackAnalysis deserialized = objectMapper.readValue(serialized, AttackAnalysis.class);

        assertEquals(original.getAttackerIp(), deserialized.getAttackerIp());
        assertEquals(original.getTargetIp(), deserialized.getTargetIp());
        assertEquals(original.getAttackStartTime(), deserialized.getAttackStartTime());
        assertEquals(original.getAttackEndTime(), deserialized.getAttackEndTime());
        assertEquals(original.getAttackDurationMs(), deserialized.getAttackDurationMs());
        assertEquals(original.getFragmentCount(), deserialized.getFragmentCount());
        assertEquals(original.getAvgFragmentSize(), deserialized.getAvgFragmentSize(), 0.001);
        assertEquals(original.getSizeReductionPercentage(), deserialized.getSizeReductionPercentage(), 0.001);
        assertEquals(original.getSummary(), deserialized.getSummary());
    }
}
