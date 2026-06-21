/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.SerializationFeature;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;

public class ContractViolationEvent implements Serializable {
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper()
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    public enum EventSource { FLINK_SIDE_OUTPUT, EDGE_STREAM_MANAGER }

    private String eventId;
    private String contractKey;
    private String contractName;
    private String contractVersion;
    private String downstream;
    private EventSource source;
    private String severity;
    private Instant eventTime;
    private Instant ingestTime;
    private String processingHost;
    private String shardId;
    private long offset;
    private int totalViolations;
    private int missingColumns;
    private int typeMismatches;
    private int extraColumns;
    private List<ViolationDetail> details;
    private String rawPayload;
    private String correctedCsv;
    private Map<String, Object> metadata;

    public ContractViolationEvent() {
        this.eventId = UUID.randomUUID().toString();
        this.ingestTime = Instant.now();
        this.metadata = new HashMap<>();
    }

    public static class ViolationDetail implements Serializable {
        private static final long serialVersionUID = 1L;
        private String violationType;
        private String columnName;
        private String expectedType;
        private String rawValue;
        private String resolvedValue;
        private String message;

        public ViolationDetail() {}

        public ViolationDetail(String violationType, String columnName, String expectedType,
                               String rawValue, String resolvedValue, String message) {
            this.violationType = violationType;
            this.columnName = columnName;
            this.expectedType = expectedType;
            this.rawValue = rawValue;
            this.resolvedValue = resolvedValue;
            this.message = message;
        }

        public String getViolationType() { return violationType; }
        public void setViolationType(String violationType) { this.violationType = violationType; }
        public String getColumnName() { return columnName; }
        public void setColumnName(String columnName) { this.columnName = columnName; }
        public String getExpectedType() { return expectedType; }
        public void setExpectedType(String expectedType) { this.expectedType = expectedType; }
        public String getRawValue() { return rawValue; }
        public void setRawValue(String rawValue) { this.rawValue = rawValue; }
        public String getResolvedValue() { return resolvedValue; }
        public void setResolvedValue(String resolvedValue) { this.resolvedValue = resolvedValue; }
        public String getMessage() { return message; }
        public void setMessage(String message) { this.message = message; }

        @Override
        public String toString() {
            return "ViolationDetail{" +
                    "type='" + violationType + '\'' +
                    ", column='" + columnName + '\'' +
                    ", expected='" + expectedType + '\'' +
                    ", raw='" + rawValue + '\'' +
                    ", resolved='" + resolvedValue + '\'' +
                    '}';
        }
    }

    public String getEventId() { return eventId; }
    public void setEventId(String eventId) { this.eventId = eventId; }
    public String getContractKey() { return contractKey; }
    public void setContractKey(String contractKey) { this.contractKey = contractKey; }
    public String getContractName() { return contractName; }
    public void setContractName(String contractName) { this.contractName = contractName; }
    public String getContractVersion() { return contractVersion; }
    public void setContractVersion(String contractVersion) { this.contractVersion = contractVersion; }
    public String getDownstream() { return downstream; }
    public void setDownstream(String downstream) { this.downstream = downstream; }
    public EventSource getSource() { return source; }
    public void setSource(EventSource source) { this.source = source; }
    public String getSeverity() { return severity; }
    public void setSeverity(String severity) { this.severity = severity; }
    public Instant getEventTime() { return eventTime; }
    public void setEventTime(Instant eventTime) { this.eventTime = eventTime; }
    public Instant getIngestTime() { return ingestTime; }
    public void setIngestTime(Instant ingestTime) { this.ingestTime = ingestTime; }
    public String getProcessingHost() { return processingHost; }
    public void setProcessingHost(String processingHost) { this.processingHost = processingHost; }
    public String getShardId() { return shardId; }
    public void setShardId(String shardId) { this.shardId = shardId; }
    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }
    public int getTotalViolations() { return totalViolations; }
    public void setTotalViolations(int totalViolations) { this.totalViolations = totalViolations; }
    public int getMissingColumns() { return missingColumns; }
    public void setMissingColumns(int missingColumns) { this.missingColumns = missingColumns; }
    public int getTypeMismatches() { return typeMismatches; }
    public void setTypeMismatches(int typeMismatches) { this.typeMismatches = typeMismatches; }
    public int getExtraColumns() { return extraColumns; }
    public void setExtraColumns(int extraColumns) { this.extraColumns = extraColumns; }
    public List<ViolationDetail> getDetails() { return details; }
    public void setDetails(List<ViolationDetail> details) { this.details = details; }
    public String getRawPayload() { return rawPayload; }
    public void setRawPayload(String rawPayload) { this.rawPayload = rawPayload; }
    public String getCorrectedCsv() { return correctedCsv; }
    public void setCorrectedCsv(String correctedCsv) { this.correctedCsv = correctedCsv; }
    public Map<String, Object> getMetadata() { return metadata; }
    public void setMetadata(Map<String, Object> metadata) { this.metadata = metadata; }

    public void addMetadata(String key, Object value) {
        if (metadata == null) metadata = new HashMap<>();
        metadata.put(key, value);
    }

    @JsonIgnore
    public boolean isReplayable() {
        return correctedCsv != null && !correctedCsv.isEmpty();
    }

    public String toJson() {
        try {
            return OBJECT_MAPPER.writeValueAsString(this);
        } catch (JsonProcessingException e) {
            return "{\"error\":\"failed_to_serialize_violation_event\",\"eventId\":\"" + eventId + "\"}";
        }
    }

    public static ContractViolationEvent fromValidation(String contractKey, String contractName, String contractVersion,
                                                        String downstream, EventSource source,
                                                        ContractValidationResult validation,
                                                        String rawPayload, String correctedCsv) {
        ContractViolationEvent event = new ContractViolationEvent();
        event.contractKey = contractKey;
        event.contractName = contractName;
        event.contractVersion = contractVersion;
        event.downstream = downstream;
        event.source = source;
        event.severity = validation.getSeverityLevel().name();
        event.eventTime = Instant.ofEpochMilli(validation.getProcessedTimestamp());
        event.totalViolations = validation.getTotalViolationCount();
        event.missingColumns = validation.getMissingCount();
        event.typeMismatches = validation.getTypeMismatchCount();
        event.extraColumns = validation.getExtraColumnCount();
        event.rawPayload = truncate(rawPayload, 8192);
        event.correctedCsv = truncate(correctedCsv, 4096);

        List<ViolationDetail> details = new ArrayList<>();
        for (ContractValidationResult.Violation v : validation.getViolations()) {
            ViolationDetail d = new ViolationDetail();
            d.setViolationType(v.getType().name());
            d.setColumnName(v.getColumnName());
            d.setExpectedType(v.getExpectedType() != null ? v.getExpectedType().name() : null);
            d.setRawValue(truncate(v.getRawValue(), 256));
            d.setMessage(v.getMessage());
            details.add(d);
        }
        event.details = details;

        return event;
    }

    private static String truncate(String s, int maxLen) {
        if (s == null) return null;
        return s.length() <= maxLen ? s : s.substring(0, maxLen) + "...[truncated]";
    }

    @Override
    public String toString() {
        return "ContractViolationEvent{" +
                "eventId='" + eventId + '\'' +
                ", contractKey='" + contractKey + '\'' +
                ", severity='" + severity + '\'' +
                ", eventTime=" + eventTime +
                ", totalViolations=" + totalViolations +
                ", missing=" + missingColumns +
                ", typeErr=" + typeMismatches +
                ", extra=" + extraColumns +
                '}';
    }
}
