/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

public class SchemaContract implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String name;
    private final String version;
    private final String description;
    private final String downstream;
    private final List<ColumnDef> orderedColumns;
    private final Map<String, ColumnDef> columnByName;
    private final Instant createdTime;
    private final boolean emitHeader;
    private final String columnSeparator;
    private final String missingColumnFiller;

    public SchemaContract(String name, String version, String downstream, List<ColumnDef> columns) {
        this(name, version, downstream, null, columns, true, ",", "");
    }

    public SchemaContract(String name, String version, String downstream, String description,
                          List<ColumnDef> columns, boolean emitHeader, String columnSeparator, String missingColumnFiller) {
        this.name = Objects.requireNonNull(name, "name");
        this.version = Objects.requireNonNull(version, "version");
        this.downstream = downstream != null ? downstream : "default";
        this.description = description;
        this.emitHeader = emitHeader;
        this.columnSeparator = columnSeparator != null ? columnSeparator : ",";
        this.missingColumnFiller = missingColumnFiller != null ? missingColumnFiller : "";
        this.createdTime = Instant.now();

        List<ColumnDef> sorted = new ArrayList<>(columns);
        sorted.sort(Comparator.comparingInt(ColumnDef::getOrder));
        this.orderedColumns = Collections.unmodifiableList(sorted);

        Map<String, ColumnDef> nameMap = new LinkedHashMap<>();
        for (ColumnDef col : orderedColumns) {
            nameMap.put(col.getName(), col);
        }
        this.columnByName = Collections.unmodifiableMap(nameMap);
    }

    public String getName() {
        return name;
    }

    public String getVersion() {
        return version;
    }

    public String getDescription() {
        return description;
    }

    public String getDownstream() {
        return downstream;
    }

    public List<ColumnDef> getOrderedColumns() {
        return orderedColumns;
    }

    public Map<String, ColumnDef> getColumnByName() {
        return columnByName;
    }

    public Instant getCreatedTime() {
        return createdTime;
    }

    public boolean isEmitHeader() {
        return emitHeader;
    }

    public String getColumnSeparator() {
        return columnSeparator;
    }

    public String getMissingColumnFiller() {
        return missingColumnFiller;
    }

    public int getColumnCount() {
        return orderedColumns.size();
    }

    public List<String> getColumnNamesInOrder() {
        return orderedColumns.stream()
                .map(ColumnDef::getName)
                .collect(Collectors.toList());
    }

    public boolean hasColumn(String columnName) {
        return columnByName.containsKey(columnName);
    }

    public ColumnDef getColumn(String columnName) {
        return columnByName.get(columnName);
    }

    public String getContractKey() {
        return downstream + ":" + name + ":v" + version;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        SchemaContract that = (SchemaContract) o;
        return emitHeader == that.emitHeader &&
                Objects.equals(name, that.name) &&
                Objects.equals(version, that.version) &&
                Objects.equals(downstream, that.downstream) &&
                Objects.equals(columnSeparator, that.columnSeparator) &&
                Objects.equals(missingColumnFiller, that.missingColumnFiller) &&
                Objects.equals(orderedColumns, that.orderedColumns);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, version, downstream, emitHeader, columnSeparator, missingColumnFiller, orderedColumns);
    }

    @Override
    public String toString() {
        return "SchemaContract{" +
                "name='" + name + '\'' +
                ", version='" + version + '\'' +
                ", downstream='" + downstream + '\'' +
                ", description='" + description + '\'' +
                ", columnCount=" + orderedColumns.size() +
                ", createdTime=" + createdTime +
                '}';
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private String name;
        private String version;
        private String downstream;
        private String description;
        private final List<ColumnDef> columns = new ArrayList<>();
        private boolean emitHeader = true;
        private String columnSeparator = ",";
        private String missingColumnFiller = "";

        public Builder name(String name) {
            this.name = name;
            return this;
        }

        public Builder version(String version) {
            this.version = version;
            return this;
        }

        public Builder downstream(String downstream) {
            this.downstream = downstream;
            return this;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder column(ColumnDef column) {
            this.columns.add(column);
            return this;
        }

        public Builder columns(List<ColumnDef> columns) {
            this.columns.addAll(columns);
            return this;
        }

        public Builder emitHeader(boolean emitHeader) {
            this.emitHeader = emitHeader;
            return this;
        }

        public Builder columnSeparator(String separator) {
            this.columnSeparator = separator;
            return this;
        }

        public Builder missingColumnFiller(String filler) {
            this.missingColumnFiller = filler;
            return this;
        }

        public SchemaContract build() {
            return new SchemaContract(name, version, downstream, description, columns, emitHeader, columnSeparator, missingColumnFiller);
        }
    }
}
