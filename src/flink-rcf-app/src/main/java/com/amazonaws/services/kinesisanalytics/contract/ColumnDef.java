/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import java.io.Serializable;
import java.util.Objects;

public class ColumnDef implements Serializable {
    private static final long serialVersionUID = 1L;

    private final String name;
    private final ColumnType type;
    private final int order;
    private final boolean nullable;
    private final String defaultValue;
    private final String description;
    private final String typeMismatchMarker;

    public ColumnDef(String name, ColumnType type, int order) {
        this(name, type, order, true, null, null, "!TYPE_ERR");
    }

    public ColumnDef(String name, ColumnType type, int order, boolean nullable, String defaultValue) {
        this(name, type, order, nullable, defaultValue, null, "!TYPE_ERR");
    }

    public ColumnDef(String name, ColumnType type, int order, boolean nullable, String defaultValue, String description, String typeMismatchMarker) {
        this.name = Objects.requireNonNull(name, "name");
        this.type = Objects.requireNonNull(type, "type");
        this.order = order;
        this.nullable = nullable;
        this.defaultValue = defaultValue;
        this.description = description;
        this.typeMismatchMarker = typeMismatchMarker != null ? typeMismatchMarker : "!TYPE_ERR";
    }

    public String getName() {
        return name;
    }

    public ColumnType getType() {
        return type;
    }

    public int getOrder() {
        return order;
    }

    public boolean isNullable() {
        return nullable;
    }

    public String getDefaultValue() {
        return defaultValue;
    }

    public String getDescription() {
        return description;
    }

    public String getTypeMismatchMarker() {
        return typeMismatchMarker;
    }

    public boolean validateType(String rawValue) {
        if (rawValue == null || rawValue.isEmpty()) {
            return nullable || defaultValue != null;
        }
        return type.validate(rawValue);
    }

    public String resolveValue(String rawValue) {
        if (rawValue == null || rawValue.isEmpty()) {
            if (defaultValue != null) {
                return defaultValue;
            }
            if (nullable) {
                return "";
            }
            return "";
        }
        if (!type.validate(rawValue)) {
            return typeMismatchMarker;
        }
        return rawValue;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        ColumnDef columnDef = (ColumnDef) o;
        return order == columnDef.order &&
                nullable == columnDef.nullable &&
                Objects.equals(name, columnDef.name) &&
                type == columnDef.type &&
                Objects.equals(defaultValue, columnDef.defaultValue) &&
                Objects.equals(description, columnDef.description) &&
                Objects.equals(typeMismatchMarker, columnDef.typeMismatchMarker);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, type, order, nullable, defaultValue, description, typeMismatchMarker);
    }

    @Override
    public String toString() {
        return "ColumnDef{" +
                "name='" + name + '\'' +
                ", type=" + type +
                ", order=" + order +
                ", nullable=" + nullable +
                ", defaultValue='" + defaultValue + '\'' +
                ", description='" + description + '\'' +
                ", typeMismatchMarker='" + typeMismatchMarker + '\'' +
                '}';
    }
}
