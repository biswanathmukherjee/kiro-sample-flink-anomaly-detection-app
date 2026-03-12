package com.amazonaws.services.msf.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

public class AttackAnalysis implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("attacker_ip")
    private String attackerIp;

    @JsonProperty("target_ip")
    private String targetIp;

    @JsonProperty("attack_start_time")
    private long attackStartTime;

    @JsonProperty("attack_end_time")
    private long attackEndTime;

    @JsonProperty("attack_duration_ms")
    private long attackDurationMs;

    @JsonProperty("fragment_count")
    private int fragmentCount;

    @JsonProperty("avg_fragment_size")
    private double avgFragmentSize;

    @JsonProperty("size_reduction_percentage")
    private double sizeReductionPercentage;

    private String summary;

    public AttackAnalysis() {
    }

    public String getAttackerIp() {
        return attackerIp;
    }

    public void setAttackerIp(String attackerIp) {
        this.attackerIp = attackerIp;
    }

    public String getTargetIp() {
        return targetIp;
    }

    public void setTargetIp(String targetIp) {
        this.targetIp = targetIp;
    }

    public long getAttackStartTime() {
        return attackStartTime;
    }

    public void setAttackStartTime(long attackStartTime) {
        this.attackStartTime = attackStartTime;
    }

    public long getAttackEndTime() {
        return attackEndTime;
    }

    public void setAttackEndTime(long attackEndTime) {
        this.attackEndTime = attackEndTime;
    }

    public long getAttackDurationMs() {
        return attackDurationMs;
    }

    public void setAttackDurationMs(long attackDurationMs) {
        this.attackDurationMs = attackDurationMs;
    }

    public int getFragmentCount() {
        return fragmentCount;
    }

    public void setFragmentCount(int fragmentCount) {
        this.fragmentCount = fragmentCount;
    }

    public double getAvgFragmentSize() {
        return avgFragmentSize;
    }

    public void setAvgFragmentSize(double avgFragmentSize) {
        this.avgFragmentSize = avgFragmentSize;
    }

    public double getSizeReductionPercentage() {
        return sizeReductionPercentage;
    }

    public void setSizeReductionPercentage(double sizeReductionPercentage) {
        this.sizeReductionPercentage = sizeReductionPercentage;
    }

    public String getSummary() {
        return summary;
    }

    public void setSummary(String summary) {
        this.summary = summary;
    }

    @Override
    public String toString() {
        return "AttackAnalysis{" +
                "attackerIp='" + attackerIp + '\'' +
                ", targetIp='" + targetIp + '\'' +
                ", attackStartTime=" + attackStartTime +
                ", attackEndTime=" + attackEndTime +
                ", attackDurationMs=" + attackDurationMs +
                ", fragmentCount=" + fragmentCount +
                ", avgFragmentSize=" + avgFragmentSize +
                ", sizeReductionPercentage=" + sizeReductionPercentage +
                ", summary='" + summary + '\'' +
                '}';
    }
}
