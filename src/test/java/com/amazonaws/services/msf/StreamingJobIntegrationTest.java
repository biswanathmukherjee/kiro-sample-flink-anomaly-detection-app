package com.amazonaws.services.msf;

import com.amazonaws.services.msf.model.AttackAnalysis;
import com.amazonaws.services.msf.model.NetworkEvent;
import com.amazonaws.services.msf.operator.AnomalyDetector;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class StreamingJobIntegrationTest {

    @BeforeEach
    void setUp() {
        CollectingSink.results.clear();
    }

    private NetworkEvent createEvent(String ipSrc, String ipDst, int packets, int bytes, long timestampStart) {
        NetworkEvent event = new NetworkEvent();
        event.setIpSrc(ipSrc);
        event.setIpDst(ipDst);
        event.setPackets(packets);
        event.setBytes(bytes);
        event.setTimestampStart(timestampStart);
        event.setTimestampEnd(timestampStart + 10);
        event.setEventType("POST");
        event.setPortSrc("443");
        event.setPortDst("8080");
        event.setIpProto("UDP");
        event.setWriterId("test-writer");
        event.setText("test event");
        return event;
    }

    @Test
    void testFullPipelineDetectsAttack() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        long baseTime = 1703875200000L;

        List<NetworkEvent> events = new ArrayList<>();
        // 15 low-packet events from the same source
        for (int i = 0; i < 15; i++) {
            events.add(createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L));
        }
        // 1 high-packet trigger event
        events.add(createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 15000L));

        DataStream<NetworkEvent> source = env.fromCollection(events);
        DataStream<AttackAnalysis> results = source
                .keyBy(NetworkEvent::getIpDst)
                .process(new AnomalyDetector());

        results.addSink(new CollectingSink());
        env.execute("Integration Test - Attack Detection");

        assertEquals(1, CollectingSink.results.size(), "Should detect exactly one attack");
        AttackAnalysis analysis = CollectingSink.results.get(0);
        assertEquals("192.168.1.100", analysis.getAttackerIp());
        assertEquals("10.0.1.50", analysis.getTargetIp());
        assertEquals(15, analysis.getFragmentCount());
    }

    @Test
    void testFullPipelineNoAttack() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        long baseTime = 1703875200000L;

        List<NetworkEvent> events = new ArrayList<>();
        // Only 5 low-packet events (below threshold)
        for (int i = 0; i < 5; i++) {
            events.add(createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L));
        }
        // 1 high-packet event
        events.add(createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 5000L));

        DataStream<NetworkEvent> source = env.fromCollection(events);
        DataStream<AttackAnalysis> results = source
                .keyBy(NetworkEvent::getIpDst)
                .process(new AnomalyDetector());

        results.addSink(new CollectingSink());
        env.execute("Integration Test - No Attack");

        assertEquals(0, CollectingSink.results.size(), "Should not detect any attack with too few events");
    }

    @Test
    void testFullPipelineMultipleKeys() throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        long baseTime = 1703875200000L;

        List<NetworkEvent> events = new ArrayList<>();

        // Attack pattern targeting IP 10.0.1.50
        for (int i = 0; i < 12; i++) {
            events.add(createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L));
        }
        events.add(createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 12000L));

        // Non-attack pattern targeting IP 10.0.2.60 (only 3 low-packet events)
        for (int i = 0; i < 3; i++) {
            events.add(createEvent("192.168.2.200", "10.0.2.60", 1, 32, baseTime + i * 1000L));
        }
        events.add(createEvent("172.16.0.30", "10.0.2.60", 200, 512, baseTime + 3000L));

        DataStream<NetworkEvent> source = env.fromCollection(events);
        DataStream<AttackAnalysis> results = source
                .keyBy(NetworkEvent::getIpDst)
                .process(new AnomalyDetector());

        results.addSink(new CollectingSink());
        env.execute("Integration Test - Multiple Keys");

        assertEquals(1, CollectingSink.results.size(), "Should detect attack only for 10.0.1.50");
        assertEquals("10.0.1.50", CollectingSink.results.get(0).getTargetIp());
    }

    private static class CollectingSink implements SinkFunction<AttackAnalysis> {
        static final List<AttackAnalysis> results = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void invoke(AttackAnalysis value, Context context) {
            results.add(value);
        }
    }
}
