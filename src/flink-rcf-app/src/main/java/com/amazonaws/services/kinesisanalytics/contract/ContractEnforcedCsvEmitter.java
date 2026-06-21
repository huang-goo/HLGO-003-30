/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.util.*;

@SuppressWarnings("serial")
public class ContractEnforcedCsvEmitter extends ProcessFunction<String, String> {
    private static final Logger logger = LoggerFactory.getLogger(ContractEnforcedCsvEmitter.class);

    public static final String PARAM_CONTRACT_DOWNSTREAM = "ContractDownstream";
    public static final String PARAM_CONTRACT_NAME = "ContractName";
    public static final String PARAM_CONTRACT_VERSION = "ContractVersion";
    public static final String PARAM_EMIT_HEADER_ON_FIRST = "EmitHeaderOnFirst";
    public static final String PARAM_VIOLATION_EVENT_RATELIMIT_PER_SEC = "ViolationEventRateLimitPerSec";
    public static final OutputTag<String> CSV_OUTPUT_TAG = new OutputTag<String>("contract-enforced-csv") {};
    public static final OutputTag<String> VIOLATION_OUTPUT_TAG = new OutputTag<String>("contract-violation-events") {};

    private final ParameterTool parameter;
    private final ContractRegistry registry;
    private final OutputTag<String> csvTag;
    private final OutputTag<String> violationTag;

    private transient ObjectMapper objectMapper;
    private transient SchemaContract activeContract;
    private transient String[] orderedColumnNames;
    private transient ColumnDef[] orderedColumnDefs;
    private transient volatile boolean headerEmitted;
    private transient String processingHost;
    private transient String csvHeaderLine;
    private transient long lastEventTimestamp;
    private transient int eventsInCurrentSecond;
    private transient int rateLimitPerSec;
    private transient long totalRecords;
    private transient long totalViolatedRecords;
    private transient long totalMissingColumns;
    private transient long totalTypeMismatches;

    public ContractEnforcedCsvEmitter(ParameterTool parameter) {
        this(parameter, new ContractRegistry(), CSV_OUTPUT_TAG, VIOLATION_OUTPUT_TAG);
    }

    public ContractEnforcedCsvEmitter(ParameterTool parameter, ContractRegistry registry) {
        this(parameter, registry, CSV_OUTPUT_TAG, VIOLATION_OUTPUT_TAG);
    }

    public ContractEnforcedCsvEmitter(ParameterTool parameter, ContractRegistry registry,
                                      OutputTag<String> csvTag, OutputTag<String> violationTag) {
        this.parameter = Objects.requireNonNull(parameter, "parameter");
        this.registry = Objects.requireNonNull(registry, "registry");
        this.csvTag = csvTag != null ? csvTag : CSV_OUTPUT_TAG;
        this.violationTag = violationTag != null ? violationTag : VIOLATION_OUTPUT_TAG;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        this.objectMapper = new ObjectMapper();
        this.headerEmitted = false;
        this.eventsInCurrentSecond = 0;
        this.lastEventTimestamp = 0;
        this.totalRecords = 0;
        this.totalViolatedRecords = 0;
        this.totalMissingColumns = 0;
        this.totalTypeMismatches = 0;

        try {
            this.processingHost = InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            this.processingHost = "unknown-host";
        }

        this.rateLimitPerSec = parameter.getInt(PARAM_VIOLATION_EVENT_RATELIMIT_PER_SEC, 100);

        String downstream = parameter.get(PARAM_CONTRACT_DOWNSTREAM, ContractRegistry.DEFAULT_DOWNSTREAM);
        String name = parameter.get(PARAM_CONTRACT_NAME, null);
        String version = parameter.get(PARAM_CONTRACT_VERSION, null);

        if (name != null && version != null) {
            this.activeContract = registry.getContract(downstream, name, version);
            if (this.activeContract == null) {
                logger.warn("Specified contract not found: downstream={}, name={}, version={}, falling back to resolver",
                        downstream, name, version);
            }
        }
        if (this.activeContract == null) {
            if (name != null) {
                this.activeContract = registry.resolve(downstream, name);
            } else {
                this.activeContract = registry.resolve(downstream);
            }
        }

        List<ColumnDef> cols = activeContract.getOrderedColumns();
        this.orderedColumnDefs = cols.toArray(new ColumnDef[0]);
        this.orderedColumnNames = cols.stream().map(ColumnDef::getName).toArray(String[]::new);

        StringBuilder headerSb = new StringBuilder();
        for (int i = 0; i < orderedColumnNames.length; i++) {
            if (i > 0) headerSb.append(activeContract.getColumnSeparator());
            headerSb.append(escapeCsv(orderedColumnNames[i], activeContract.getColumnSeparator()));
        }
        this.csvHeaderLine = headerSb.toString();

        logger.info("ContractEnforcedCsvEmitter initialized: " +
                        "\n  registry: {} contracts, {} downstreams" +
                        "\n  active-contract: {}" +
                        "\n  columns: {}" +
                        "\n  emit-header: {}, separator: '{}', missing-filler: '{}'" +
                        "\n  rate-limit: {} violation events/sec",
                registry.size(), registry.listDownstreams().size(),
                activeContract.getContractKey(),
                activeContract.getColumnCount(),
                activeContract.isEmitHeader(), activeContract.getColumnSeparator(), activeContract.getMissingColumnFiller(),
                rateLimitPerSec);
        logger.debug("Header line: {}", csvHeaderLine);
    }

    @Override
    public void processElement(String jsonPayload, Context ctx, Collector<String> mainOutput) throws Exception {
        totalRecords++;

        ContractValidationResult.Builder validationBuilder = ContractValidationResult.builder()
                .contractKey(activeContract.getContractKey())
                .processedTimestamp(System.currentTimeMillis());

        JsonNode rootNode;
        try {
            rootNode = objectMapper.readTree(jsonPayload);
            if (rootNode == null || !rootNode.isObject()) {
                validationBuilder.addViolation(ContractValidationResult.ViolationType.PARSE_ERROR,
                        null, "JSON payload is not an object: " + (rootNode == null ? "null" : rootNode.getNodeType()));
                rootNode = objectMapper.createObjectNode();
            }
        } catch (Exception e) {
            validationBuilder.addViolation(ContractValidationResult.ViolationType.PARSE_ERROR,
                    null, "Failed to parse JSON: " + e.getMessage());
            rootNode = objectMapper.createObjectNode();
        }

        Set<String> jsonFieldNames = new HashSet<>();
        if (rootNode.isObject()) {
            Iterator<String> it = rootNode.fieldNames();
            while (it.hasNext()) jsonFieldNames.add(it.next());
        }

        StringBuilder csvLine = new StringBuilder();
        if (activeContract.isEmitHeader() && !headerEmitted) {
            ctx.output(csvTag, csvHeaderLine);
            headerEmitted = true;
        }

        for (int i = 0; i < orderedColumnDefs.length; i++) {
            ColumnDef col = orderedColumnDefs[i];
            String colName = col.getName();
            String rawValue = null;

            if (jsonFieldNames.contains(colName)) {
                JsonNode field = rootNode.get(colName);
                if (field != null && !field.isNull()) {
                    rawValue = field.isValueNode() ? field.asText() : field.toString();
                }
                jsonFieldNames.remove(colName);
            }

            boolean isMissing = rawValue == null || rawValue.isEmpty();
            if (isMissing) {
                if (col.getDefaultValue() == null && !col.isNullable()) {
                    validationBuilder.addViolation(
                            ContractValidationResult.ViolationType.NULL_NONNULLABLE_COLUMN,
                            colName, col.getType(), null,
                            "Non-nullable column missing value and no default");
                } else if (col.getDefaultValue() == null) {
                    validationBuilder.addViolation(
                            ContractValidationResult.ViolationType.MISSING_COLUMN,
                            colName, col.getType(), null,
                            "Column missing from payload, filling with empty string");
                }
            } else {
                if (!col.getType().validate(rawValue)) {
                    validationBuilder.addViolation(
                            ContractValidationResult.ViolationType.TYPE_MISMATCH,
                            colName, col.getType(), rawValue,
                            "Value does not match expected type " + col.getType());
                }
            }

            String resolved = col.resolveValue(rawValue);
            if (isMissing && resolved.isEmpty() && !activeContract.getMissingColumnFiller().isEmpty()) {
                resolved = activeContract.getMissingColumnFiller();
            }

            if (i > 0) csvLine.append(activeContract.getColumnSeparator());
            csvLine.append(escapeCsv(resolved, activeContract.getColumnSeparator()));
        }

        for (String extraField : jsonFieldNames) {
            validationBuilder.addViolation(
                    ContractValidationResult.ViolationType.EXTRA_COLUMN,
                    extraField, null,
                    rootNode.has(extraField) ? safeText(rootNode.get(extraField)) : null,
                    "Extra column not defined in contract");
        }

        String csvOutput = csvLine.toString();
        ContractValidationResult validation = validationBuilder
                .enforcedCsvLine(csvOutput)
                .build();

        ctx.output(csvTag, csvOutput);
        mainOutput.collect(jsonPayload);

        if (validation.hasViolations()) {
            totalViolatedRecords++;
            totalMissingColumns += validation.getMissingCount();
            totalTypeMismatches += validation.getTypeMismatchCount();

            if (checkRateLimit()) {
                ContractViolationEvent event = ContractViolationEvent.fromValidation(
                        activeContract.getContractKey(),
                        activeContract.getName(),
                        activeContract.getVersion(),
                        activeContract.getDownstream(),
                        ContractViolationEvent.EventSource.FLINK_SIDE_OUTPUT,
                        validation,
                        jsonPayload,
                        csvOutput);
                event.setProcessingHost(processingHost);
                event.addMetadata("totalRecordsProcessed", totalRecords);
                event.addMetadata("totalViolatedRecords", totalViolatedRecords);
                event.addMetadata("cumulativeMissingColumns", totalMissingColumns);
                event.addMetadata("cumulativeTypeMismatches", totalTypeMismatches);

                ctx.output(violationTag, event.toJson());
            }

            if (logger.isDebugEnabled() || totalViolatedRecords < 10 || totalViolatedRecords % 1000 == 0) {
                logger.warn("Contract violation detected: {} | {}",
                        validation.getSummary(), jsonPayload.length() > 200 ? jsonPayload.substring(0, 200) + "..." : jsonPayload);
            }
        }

        if (totalRecords % 100000 == 0) {
            logger.info("ContractEnforcedCsvEmitter stats - processed: {}, violations: {} ({}%), " +
                            "missing-cols: {}, type-mismatches: {}",
                    totalRecords, totalViolatedRecords,
                    String.format("%.2f", 100.0 * totalViolatedRecords / totalRecords),
                    totalMissingColumns, totalTypeMismatches);
        }
    }

    private boolean checkRateLimit() {
        long now = System.currentTimeMillis() / 1000;
        if (now != lastEventTimestamp) {
            lastEventTimestamp = now;
            eventsInCurrentSecond = 0;
        }
        eventsInCurrentSecond++;
        if (eventsInCurrentSecond > rateLimitPerSec) {
            return false;
        }
        return true;
    }

    private static String safeText(JsonNode node) {
        if (node == null) return null;
        if (node.isValueNode()) return node.asText();
        return node.toString();
    }

    private static String escapeCsv(String value, String separator) {
        if (value == null) return "";
        boolean needQuote = value.contains(separator) || value.contains("\"") || value.contains("\n") || value.contains("\r");
        if (needQuote) {
            return "\"" + value.replace("\"", "\"\"") + "\"";
        }
        return value;
    }

    @Override
    public void close() throws Exception {
        super.close();
        logger.info("ContractEnforcedCsvEmitter closing - final stats: " +
                        "processed={}, violated={}({}%), missing-cols={}, type-mismatches={}",
                totalRecords, totalViolatedRecords,
                totalRecords > 0 ? String.format("%.2f", 100.0 * totalViolatedRecords / totalRecords) : "0.00",
                totalMissingColumns, totalTypeMismatches);
    }

    public SchemaContract getActiveContract() {
        return activeContract;
    }

    public ContractRegistry getRegistry() {
        return registry;
    }
}
