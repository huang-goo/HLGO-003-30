/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import java.io.Serializable;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

public class ContractRegistry implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final String DEFAULT_DOWNSTREAM = "s3-warehouse";

    private final Map<String, SchemaContract> contractsByKey = new ConcurrentHashMap<>();
    private final Map<String, List<SchemaContract>> contractsByDownstream = new ConcurrentHashMap<>();
    private SchemaContract defaultContract;

    public ContractRegistry() {
        initializeBuiltinContracts();
    }

    private void initializeBuiltinContracts() {
        SchemaContract tepV1 = buildTepContractV1();
        register(tepV1);
        this.defaultContract = tepV1;

        SchemaContract tepV2 = buildTepContractV2();
        register(tepV2);

        SchemaContract anomalyReportV1 = buildAnomalyReportContractV1();
        register(anomalyReportV1);
    }

    private SchemaContract buildTepContractV1() {
        List<ColumnDef> cols = new ArrayList<>();
        cols.add(new ColumnDef("timestamp", ColumnType.TIMESTAMP_EPOCH_MS, 0, false, null, "事件时间戳（毫秒）", "!TS_ERR"));
        cols.add(new ColumnDef("factory", ColumnType.STRING, 1, false, "test-factory-1", "工厂标识", null));
        cols.add(new ColumnDef("device_id", ColumnType.STRING, 2, true, "device-001", "设备ID", null));
        for (int i = 1; i <= 22; i++) {
            cols.add(new ColumnDef("xmeas_" + i, ColumnType.DOUBLE, i + 2, true, "0.0",
                    "连续测量变量 XMEAS(" + i + ")", "!D_ERR"));
        }
        return SchemaContract.builder()
                .name("tep-measurements")
                .version("1.0")
                .downstream(DEFAULT_DOWNSTREAM)
                .description("TEP田纳西伊斯曼过程测量数据契约v1.0 - 基础22个连续测量变量")
                .columns(cols)
                .emitHeader(true)
                .columnSeparator(",")
                .missingColumnFiller("")
                .build();
    }

    private SchemaContract buildTepContractV2() {
        List<ColumnDef> cols = new ArrayList<>();
        cols.add(new ColumnDef("timestamp", ColumnType.TIMESTAMP_ISO8601, 0, false, null, "事件时间戳 ISO8601", "!TS_ERR"));
        cols.add(new ColumnDef("factory", ColumnType.STRING, 1, false, "test-factory-1", "工厂标识", null));
        cols.add(new ColumnDef("device_id", ColumnType.STRING, 2, true, "device-001", "设备ID", null));
        cols.add(new ColumnDef("record_id", ColumnType.STRING, 3, true, null, "记录唯一ID", null));
        cols.add(new ColumnDef("batch_id", ColumnType.INTEGER, 4, true, "0", "批次号", "!I_ERR"));
        for (int i = 1; i <= 22; i++) {
            cols.add(new ColumnDef("xmeas_" + i, ColumnType.DOUBLE, i + 4, true, "0.0",
                    "连续测量变量 XMEAS(" + i + ")", "!D_ERR"));
        }
        for (int i = 23; i <= 41; i++) {
            cols.add(new ColumnDef("xmeas_" + i, ColumnType.DOUBLE, i + 4, true, "NaN",
                    "采样分析变量 XMEAS(" + i + ")", "!D_ERR"));
        }
        for (int i = 1; i <= 12; i++) {
            cols.add(new ColumnDef("xmv_" + i, ColumnType.DOUBLE, i + 44, true, "0.0",
                    "操纵变量 XMV(" + i + ")", "!D_ERR"));
        }
        return SchemaContract.builder()
                .name("tep-measurements")
                .version("2.0")
                .downstream(DEFAULT_DOWNSTREAM)
                .description("TEP田纳西伊斯曼过程测量数据契约v2.0 - 完整41测量+12操纵变量，ISO时间戳")
                .columns(cols)
                .emitHeader(true)
                .columnSeparator(",")
                .missingColumnFiller("")
                .build();
    }

    private SchemaContract buildAnomalyReportContractV1() {
        List<ColumnDef> cols = new ArrayList<>();
        cols.add(new ColumnDef("timestamp", ColumnType.TIMESTAMP_EPOCH_MS, 0, false, null, "检测时间戳", "!TS_ERR"));
        cols.add(new ColumnDef("factory", ColumnType.STRING, 1, false, "test-factory-1", "工厂标识", null));
        cols.add(new ColumnDef("anomaly_score_stream6", ColumnType.DOUBLE, 2, true, "0.0", "Stream6异常分", "!D_ERR"));
        cols.add(new ColumnDef("anomaly_score_stream9", ColumnType.DOUBLE, 3, true, "0.0", "Stream9异常分", "!D_ERR"));
        cols.add(new ColumnDef("anomaly_score_stream_11", ColumnType.DOUBLE, 4, true, "0.0", "Stream11异常分", "!D_ERR"));
        cols.add(new ColumnDef("anomaly_score", ColumnType.DOUBLE, 5, true, "0.0", "整体异常分", "!D_ERR"));
        cols.add(new ColumnDef("severity", ColumnType.STRING, 6, true, "LOW", "严重等级 LOW/MEDIUM/HIGH/CRITICAL", null));
        cols.add(new ColumnDef("is_anomaly", ColumnType.BOOLEAN, 7, true, "false", "是否异常", "!B_ERR"));
        return SchemaContract.builder()
                .name("anomaly-report")
                .version("1.0")
                .downstream("anomaly-monitor")
                .description("异常检测报告数据契约v1.0")
                .columns(cols)
                .emitHeader(true)
                .columnSeparator(",")
                .missingColumnFiller("")
                .build();
    }

    public void register(SchemaContract contract) {
        Objects.requireNonNull(contract, "contract");
        contractsByKey.put(contract.getContractKey(), contract);
        contractsByDownstream.computeIfAbsent(contract.getDownstream(), k -> Collections.synchronizedList(new ArrayList<>()))
                .add(contract);
        if (defaultContract == null) {
            defaultContract = contract;
        }
    }

    public SchemaContract getDefault() {
        return defaultContract;
    }

    public void setDefault(SchemaContract contract) {
        Objects.requireNonNull(contract, "contract");
        this.defaultContract = contract;
        if (!contractsByKey.containsKey(contract.getContractKey())) {
            register(contract);
        }
    }

    public SchemaContract getContract(String downstream, String name, String version) {
        String key = (downstream != null ? downstream : DEFAULT_DOWNSTREAM) + ":" + name + ":v" + version;
        return contractsByKey.get(key);
    }

    public SchemaContract resolve(String downstream, String name) {
        List<SchemaContract> list = contractsByDownstream.get(downstream != null ? downstream : DEFAULT_DOWNSTREAM);
        if (list == null || list.isEmpty()) {
            return defaultContract;
        }
        SchemaContract match = list.stream()
                .filter(c -> c.getName().equals(name))
                .max(Comparator.comparing(SchemaContract::getVersion))
                .orElse(null);
        return match != null ? match : list.stream().max(Comparator.comparing(SchemaContract::getVersion)).orElse(defaultContract);
    }

    public SchemaContract resolve(String downstream) {
        List<SchemaContract> list = contractsByDownstream.get(downstream != null ? downstream : DEFAULT_DOWNSTREAM);
        if (list == null || list.isEmpty()) {
            return defaultContract;
        }
        return list.stream().max(Comparator.comparing(SchemaContract::getVersion)).orElse(defaultContract);
    }

    public List<SchemaContract> listByDownstream(String downstream) {
        List<SchemaContract> list = contractsByDownstream.get(downstream);
        return list != null ? Collections.unmodifiableList(list) : Collections.emptyList();
    }

    public Set<String> listDownstreams() {
        return Collections.unmodifiableSet(contractsByDownstream.keySet());
    }

    public Collection<SchemaContract> listAll() {
        return Collections.unmodifiableCollection(contractsByKey.values());
    }

    public int size() {
        return contractsByKey.size();
    }

    public String dumpRegistryInfo() {
        StringBuilder sb = new StringBuilder();
        sb.append("=== ContractRegistry Info ===\n");
        sb.append("Total contracts: ").append(size()).append("\n");
        sb.append("Default contract: ").append(defaultContract != null ? defaultContract.getContractKey() : "NONE").append("\n");
        for (String ds : listDownstreams()) {
            sb.append("\n[Downstream: ").append(ds).append("]\n");
            List<SchemaContract> contracts = listByDownstream(ds);
            for (SchemaContract c : contracts) {
                sb.append("  - ").append(c.getContractKey())
                        .append(" | ").append(c.getName())
                        .append(" v").append(c.getVersion())
                        .append(" | columns=").append(c.getColumnCount())
                        .append(" | ").append(c.getDescription() != null ? c.getDescription() : "")
                        .append("\n");
            }
        }
        sb.append("==============================\n");
        return sb.toString();
    }
}
