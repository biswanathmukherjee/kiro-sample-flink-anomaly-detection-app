package com.amazonaws.services.msf.operator;

import com.amazonaws.services.msf.model.AttackAnalysis;
import com.amazonaws.services.msf.model.NetworkEvent;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.operators.KeyedProcessOperator;
import org.apache.flink.streaming.api.watermark.Watermark;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AnomalyDetectorTest {

    private KeyedOneInputStreamOperatorTestHarness<String, NetworkEvent, AttackAnalysis> harness;

    @BeforeEach
    void setUp() throws Exception {
        AnomalyDetector detector = new AnomalyDetector();
        KeyedProcessOperator<String, NetworkEvent, AttackAnalysis> operator = new KeyedProcessOperator<>(detector);
        harness = new KeyedOneInputStreamOperatorTestHarness<>(
                operator,
                NetworkEvent::getIpDst,
                Types.STRING
        );
        harness.open();
    }

    @AfterEach
    void tearDown() throws Exception {
        if (harness != null) {
            harness.close();
        }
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
    void testValidAttackPattern() throws Exception {
        long baseTime = 1703875200000L;

        // Send 15 low-packet events
        for (int i = 0; i < 15; i++) {
            NetworkEvent event = createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }

        // Send 1 high-packet trigger event
        NetworkEvent trigger = createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 15000L);
        harness.processElement(new StreamRecord<>(trigger, trigger.getTimestampStart()));

        // Advance watermark past all events
        harness.processWatermark(new Watermark(baseTime + 100000L));

        List<StreamRecord<? extends AttackAnalysis>> output = harness.extractOutputStreamRecords();
        assertEquals(1, output.size());

        AttackAnalysis analysis = output.get(0).getValue();
        assertEquals("192.168.1.100", analysis.getAttackerIp());
        assertEquals("10.0.1.50", analysis.getTargetIp());
        assertEquals(15, analysis.getFragmentCount());
        assertEquals(32.0, analysis.getAvgFragmentSize(), 0.001);

        // attackStartTime = min timestampStart of fragments = baseTime
        assertEquals(baseTime, analysis.getAttackStartTime());
        // attackEndTime = trigger.getTimestampEnd() = baseTime + 15000 + 10
        assertEquals(baseTime + 15010L, analysis.getAttackEndTime());
        // duration = endTime - startTime
        assertEquals(15010L, analysis.getAttackDurationMs());

        // sizeReduction = ((1024 - 32) / 1024) * 100 = 96.875%
        assertEquals(96.875, analysis.getSizeReductionPercentage(), 0.001);

        assertNotNull(analysis.getSummary());
        assertTrue(analysis.getSummary().contains("192.168.1.100"));
        assertTrue(analysis.getSummary().contains("10.0.1.50"));
    }

    @Test
    void testTooFewLowPacketEvents() throws Exception {
        long baseTime = 1703875200000L;

        // Send only 5 low-packet events (below MIN_FRAGMENT_COUNT of 10)
        for (int i = 0; i < 5; i++) {
            NetworkEvent event = createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }

        // Send 1 high-packet trigger event
        NetworkEvent trigger = createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 5000L);
        harness.processElement(new StreamRecord<>(trigger, trigger.getTimestampStart()));

        harness.processWatermark(new Watermark(baseTime + 100000L));

        List<StreamRecord<? extends AttackAnalysis>> output = harness.extractOutputStreamRecords();
        assertEquals(0, output.size(), "Should not detect attack with fewer than 10 low-packet events");
    }

    @Test
    void testOnlyHighPacketEvents() throws Exception {
        long baseTime = 1703875200000L;

        // Send only high-packet events (no low-packet accumulation)
        for (int i = 0; i < 5; i++) {
            NetworkEvent event = createEvent("192.168.1.100", "10.0.1.50", 250, 1024, baseTime + i * 1000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }

        harness.processWatermark(new Watermark(baseTime + 100000L));

        List<StreamRecord<? extends AttackAnalysis>> output = harness.extractOutputStreamRecords();
        assertEquals(0, output.size(), "Should not detect attack with only high-packet events");
    }

    @Test
    void testEventsOutsideTimeWindow() throws Exception {
        long baseTime = 1703875200000L;

        // Send 15 low-packet events spaced 5000ms apart (total span = 70000ms > 60000ms)
        for (int i = 0; i < 15; i++) {
            NetworkEvent event = createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 5000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }

        // High-packet trigger event after all low-packet events
        // Last low-packet event is at baseTime + 14*5000 = baseTime + 70000
        // Trigger at baseTime + 75000
        // Time window from min (baseTime) to trigger (baseTime+75000) = 75000ms > 60000ms
        NetworkEvent trigger = createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 75000L);
        harness.processElement(new StreamRecord<>(trigger, trigger.getTimestampStart()));

        harness.processWatermark(new Watermark(baseTime + 200000L));

        List<StreamRecord<? extends AttackAnalysis>> output = harness.extractOutputStreamRecords();
        assertEquals(0, output.size(), "Should not detect attack when events span more than 1 minute");
    }

    @Test
    void testMultipleAttackPatterns() throws Exception {
        long baseTime = 1703875200000L;

        // First attack pattern: 15 low-packet events + 1 high-packet event
        for (int i = 0; i < 15; i++) {
            NetworkEvent event = createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }
        NetworkEvent trigger1 = createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 15000L);
        harness.processElement(new StreamRecord<>(trigger1, trigger1.getTimestampStart()));

        // Second attack pattern: 12 low-packet events + 1 high-packet event (same destination IP)
        long baseTime2 = baseTime + 120000L; // well after first attack
        for (int i = 0; i < 12; i++) {
            NetworkEvent event = createEvent("192.168.1.200", "10.0.1.50", 1, 64, baseTime2 + i * 1000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }
        NetworkEvent trigger2 = createEvent("172.16.0.30", "10.0.1.50", 300, 2048, baseTime2 + 12000L);
        harness.processElement(new StreamRecord<>(trigger2, trigger2.getTimestampStart()));

        harness.processWatermark(new Watermark(baseTime2 + 200000L));

        List<StreamRecord<? extends AttackAnalysis>> output = harness.extractOutputStreamRecords();
        assertEquals(2, output.size(), "Should detect two separate attack patterns");

        AttackAnalysis first = output.get(0).getValue();
        assertEquals("192.168.1.100", first.getAttackerIp());
        assertEquals(15, first.getFragmentCount());

        AttackAnalysis second = output.get(1).getValue();
        assertEquals("192.168.1.200", second.getAttackerIp());
        assertEquals(12, second.getFragmentCount());
    }

    @Test
    void testTimerClearsState() throws Exception {
        long baseTime = 1703875200000L;

        // Send 12 low-packet events
        for (int i = 0; i < 12; i++) {
            NetworkEvent event = createEvent("192.168.1.100", "10.0.1.50", 1, 32, baseTime + i * 1000L);
            harness.processElement(new StreamRecord<>(event, event.getTimestampStart()));
        }

        // Advance watermark past the timer deadline (baseTime + 60000)
        // Each event registers a timer at timestampStart + 60000
        // The first timer fires at baseTime + 60000
        harness.processWatermark(new Watermark(baseTime + 70000L));

        // Now send a high-packet event - state should have been cleared by timer
        NetworkEvent trigger = createEvent("172.16.0.25", "10.0.1.50", 250, 1024, baseTime + 80000L);
        harness.processElement(new StreamRecord<>(trigger, trigger.getTimestampStart()));

        harness.processWatermark(new Watermark(baseTime + 200000L));

        List<StreamRecord<? extends AttackAnalysis>> output = harness.extractOutputStreamRecords();
        assertEquals(0, output.size(), "Timer should have cleared state, preventing attack detection");
    }
}
