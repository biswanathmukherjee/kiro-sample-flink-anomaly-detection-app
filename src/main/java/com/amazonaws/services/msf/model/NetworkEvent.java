package com.amazonaws.services.msf.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;

@JsonIgnoreProperties(ignoreUnknown = true)
public class NetworkEvent implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("event_type")
    private String eventType;

    @JsonProperty("ip_src")
    private String ipSrc;

    @JsonProperty("ip_dst")
    private String ipDst;

    @JsonProperty("port_src")
    private String portSrc;

    @JsonProperty("port_dst")
    private String portDst;

    @JsonProperty("ip_proto")
    private String ipProto;

    @JsonProperty("timestamp_start")
    private long timestampStart;

    @JsonProperty("timestamp_end")
    private long timestampEnd;

    private int packets;

    private int bytes;

    @JsonProperty("writer_id")
    private String writerId;

    private String text;

    public NetworkEvent() {
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getIpSrc() {
        return ipSrc;
    }

    public void setIpSrc(String ipSrc) {
        this.ipSrc = ipSrc;
    }

    public String getIpDst() {
        return ipDst;
    }

    public void setIpDst(String ipDst) {
        this.ipDst = ipDst;
    }

    public String getPortSrc() {
        return portSrc;
    }

    public void setPortSrc(String portSrc) {
        this.portSrc = portSrc;
    }

    public String getPortDst() {
        return portDst;
    }

    public void setPortDst(String portDst) {
        this.portDst = portDst;
    }

    public String getIpProto() {
        return ipProto;
    }

    public void setIpProto(String ipProto) {
        this.ipProto = ipProto;
    }

    public long getTimestampStart() {
        return timestampStart;
    }

    public void setTimestampStart(long timestampStart) {
        this.timestampStart = timestampStart;
    }

    public long getTimestampEnd() {
        return timestampEnd;
    }

    public void setTimestampEnd(long timestampEnd) {
        this.timestampEnd = timestampEnd;
    }

    public int getPackets() {
        return packets;
    }

    public void setPackets(int packets) {
        this.packets = packets;
    }

    public int getBytes() {
        return bytes;
    }

    public void setBytes(int bytes) {
        this.bytes = bytes;
    }

    public String getWriterId() {
        return writerId;
    }

    public void setWriterId(String writerId) {
        this.writerId = writerId;
    }

    public String getText() {
        return text;
    }

    public void setText(String text) {
        this.text = text;
    }
}
