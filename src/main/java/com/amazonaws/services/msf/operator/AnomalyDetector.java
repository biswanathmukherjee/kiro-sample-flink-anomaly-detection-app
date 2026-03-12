package com.amazonaws.services.msf.operator;

import com.amazonaws.services.msf.model.AttackAnalysis;
import com.amazonaws.services.msf.model.NetworkEvent;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class AnomalyDetector extends KeyedProcessFunction<String, NetworkEvent, AttackAnalysis> {

    private static final long serialVersionUID = 1L;

    private static final int LOW_PACKET_THRESHOLD = 10;
    private static final int MIN_FRAGMENT_COUNT = 10;
    private static final int MAX_FRAGMENT_COUNT = 30;
    private static final long TIME_WINDOW_MS = 60_000;

    private transient ValueState<List<NetworkEvent>> lowPacketEvents;

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<List<NetworkEvent>> descriptor = new ValueStateDescriptor<>(
                "low-packet-events",
                TypeInformation.of(new TypeHint<List<NetworkEvent>>() {}));
        lowPacketEvents = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(NetworkEvent event, Context ctx, Collector<AttackAnalysis> out) throws Exception {
        List<NetworkEvent> events = lowPacketEvents.value();
        if (events == null) {
            events = new ArrayList<>();
        }

        if (event.getPackets() < LOW_PACKET_THRESHOLD) {
            // Low-packet event - accumulate
            events.add(event);
            if (events.size() > MAX_FRAGMENT_COUNT) {
                events.remove(0); // trim oldest
            }
            lowPacketEvents.update(events);
            // Register timer for cleanup
            ctx.timerService().registerEventTimeTimer(event.getTimestampStart() + TIME_WINDOW_MS);
        } else {
            // High-packet event - check for attack pattern
            int fragmentCount = events.size();
            if (fragmentCount >= MIN_FRAGMENT_COUNT && fragmentCount <= MAX_FRAGMENT_COUNT) {
                // Check time window
                long minTime = events.stream().mapToLong(NetworkEvent::getTimestampStart).min().orElse(0);
                long maxTime = event.getTimestampStart();
                if ((maxTime - minTime) <= TIME_WINDOW_MS) {
                    // ATTACK DETECTED - compute analysis
                    AttackAnalysis analysis = computeAnalysis(events, event);
                    out.collect(analysis);
                }
            }
            // Clear state after high-packet event
            lowPacketEvents.clear();
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<AttackAnalysis> out) throws Exception {
        // Clean stale state
        lowPacketEvents.clear();
    }

    private AttackAnalysis computeAnalysis(List<NetworkEvent> fragments, NetworkEvent trigger) {
        // Most frequent attacker IP
        String attackerIp = fragments.stream()
                .collect(Collectors.groupingBy(NetworkEvent::getIpSrc, Collectors.counting()))
                .entrySet().stream()
                .max(Map.Entry.comparingByValue())
                .map(Map.Entry::getKey)
                .orElse("unknown");

        String targetIp = fragments.get(0).getIpDst();
        long startTime = fragments.stream().mapToLong(NetworkEvent::getTimestampStart).min().orElse(0);
        long endTime = trigger.getTimestampEnd();
        long duration = endTime - startTime;
        int fragmentCount = fragments.size();
        double avgFragSize = fragments.stream().mapToInt(NetworkEvent::getBytes).average().orElse(0);
        double sizeReduction = trigger.getBytes() > 0
                ? ((trigger.getBytes() - avgFragSize) / trigger.getBytes()) * 100.0
                : 0.0;

        AttackAnalysis analysis = new AttackAnalysis();
        analysis.setAttackerIp(attackerIp);
        analysis.setTargetIp(targetIp);
        analysis.setAttackStartTime(startTime);
        analysis.setAttackEndTime(endTime);
        analysis.setAttackDurationMs(duration);
        analysis.setFragmentCount(fragmentCount);
        analysis.setAvgFragmentSize(avgFragSize);
        analysis.setSizeReductionPercentage(sizeReduction);
        analysis.setSummary(String.format(
                "Attack detected from %s to %s: %d fragments over %dms, avg fragment size %.1f bytes, %.1f%% size reduction",
                attackerIp, targetIp, fragmentCount, duration, avgFragSize, sizeReduction));
        return analysis;
    }
}
