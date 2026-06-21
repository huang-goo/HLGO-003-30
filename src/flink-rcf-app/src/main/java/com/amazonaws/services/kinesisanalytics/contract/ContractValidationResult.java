/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import java.io.Serializable;
import java.util.*;

public class ContractValidationResult implements Serializable {
    private static final long serialVersionUID = 1L;

    public enum ViolationType implements Serializable {
        MISSING_COLUMN,
        TYPE_MISMATCH,
        NULL_NONNULLABLE_COLUMN,
        EXTRA_COLUMN,
        PARSE_ERROR
    }

    public static class Violation implements Serializable {
        private static final long serialVersionUID = 1L;
        private final ViolationType type;
        private final String columnName;
        private final ColumnType expectedType;
        private final String rawValue;
        private final String message;

        public Violation(ViolationType type, String columnName, String message) {
            this(type, columnName, null, null, message);
        }

        public Violation(ViolationType type, String columnName, ColumnType expectedType, String rawValue, String message) {
            this.type = Objects.requireNonNull(type, "type");
            this.columnName = columnName;
            this.expectedType = expectedType;
            this.rawValue = rawValue;
            this.message = message;
        }

        public ViolationType getType() { return type; }
        public String getColumnName() { return columnName; }
        public ColumnType getExpectedType() { return expectedType; }
        public String getRawValue() { return rawValue; }
        public String getMessage() { return message; }

        @Override
        public String toString() {
            StringBuilder sb = new StringBuilder();
            sb.append(type).append("[column=").append(columnName);
            if (expectedType != null) sb.append(", expected=").append(expectedType);
            if (rawValue != null) sb.append(", raw='").append(rawValue).append("'");
            if (message != null) sb.append(", msg='").append(message).append("'");
            sb.append("]");
            return sb.toString();
        }
    }

    private final boolean passed;
    private final String contractKey;
    private final List<Violation> violations;
    private final long processedTimestamp;
    private final int missingCount;
    private final int typeMismatchCount;
    private final int extraColumnCount;
    private final String enforcedCsvLine;

    private ContractValidationResult(Builder builder) {
        this.contractKey = builder.contractKey;
        this.violations = Collections.unmodifiableList(new ArrayList<>(builder.violations));
        this.processedTimestamp = builder.processedTimestamp;
        this.enforcedCsvLine = builder.enforcedCsvLine;

        int miss = 0, tm = 0, extra = 0;
        for (Violation v : violations) {
            switch (v.getType()) {
                case MISSING_COLUMN:
                case NULL_NONNULLABLE_COLUMN:
                    miss++;
                    break;
                case TYPE_MISMATCH:
                    tm++;
                    break;
                case EXTRA_COLUMN:
                    extra++;
                    break;
                default:
                    break;
            }
        }
        this.missingCount = miss;
        this.typeMismatchCount = tm;
        this.extraColumnCount = extra;
        this.passed = violations.isEmpty();
    }

    public boolean isPassed() { return passed; }
    public boolean hasViolations() { return !violations.isEmpty(); }
    public String getContractKey() { return contractKey; }
    public List<Violation> getViolations() { return violations; }
    public long getProcessedTimestamp() { return processedTimestamp; }
    public int getMissingCount() { return missingCount; }
    public int getTypeMismatchCount() { return typeMismatchCount; }
    public int getExtraColumnCount() { return extraColumnCount; }
    public int getTotalViolationCount() { return violations.size(); }
    public String getEnforcedCsvLine() { return enforcedCsvLine; }

    public SeverityLevel getSeverityLevel() {
        if (passed) return SeverityLevel.OK;
        if (missingCount > 0 || typeMismatchCount > 2) return SeverityLevel.CRITICAL;
        if (typeMismatchCount > 0) return SeverityLevel.WARNING;
        return SeverityLevel.INFO;
    }

    public List<Violation> getViolationsByType(ViolationType type) {
        List<Violation> result = new ArrayList<>();
        for (Violation v : violations) {
            if (v.getType() == type) result.add(v);
        }
        return Collections.unmodifiableList(result);
    }

    public String getSummary() {
        StringBuilder sb = new StringBuilder();
        sb.append("ValidationResult{contract=").append(contractKey)
                .append(", passed=").append(passed)
                .append(", total=").append(violations.size())
                .append(", missing=").append(missingCount)
                .append(", typeErr=").append(typeMismatchCount)
                .append(", extra=").append(extraColumnCount)
                .append(", severity=").append(getSeverityLevel())
                .append("}");
        return sb.toString();
    }

    public enum SeverityLevel { OK, INFO, WARNING, CRITICAL }

    public static Builder builder() { return new Builder(); }

    public static class Builder {
        private String contractKey;
        private final List<Violation> violations = new ArrayList<>();
        private long processedTimestamp = System.currentTimeMillis();
        private String enforcedCsvLine;

        public Builder contractKey(String contractKey) { this.contractKey = contractKey; return this; }
        public Builder processedTimestamp(long ts) { this.processedTimestamp = ts; return this; }
        public Builder enforcedCsvLine(String line) { this.enforcedCsvLine = line; return this; }

        public Builder addViolation(Violation v) { this.violations.add(v); return this; }

        public Builder addViolation(ViolationType type, String columnName, String message) {
            this.violations.add(new Violation(type, columnName, message));
            return this;
        }

        public Builder addViolation(ViolationType type, String columnName, ColumnType expectedType, String rawValue, String message) {
            this.violations.add(new Violation(type, columnName, expectedType, rawValue, message));
            return this;
        }

        public Builder addAllViolations(List<Violation> vs) { this.violations.addAll(vs); return this; }

        public ContractValidationResult build() {
            return new ContractValidationResult(this);
        }
    }
}
