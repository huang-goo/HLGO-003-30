/*Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
SPDX-License-Identifier: MIT-0 */

package com.amazonaws.services.kinesisanalytics.contract;

import java.io.Serializable;

public enum ColumnType implements Serializable {
    STRING {
        @Override
        public boolean validate(String value) {
            return true;
        }
        @Override
        public Object normalize(String value) {
            return value;
        }
    },
    INTEGER {
        @Override
        public boolean validate(String value) {
            if (value == null || value.isEmpty()) return false;
            try {
                Long.parseLong(value);
                return true;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        @Override
        public Object normalize(String value) {
            try {
                return Long.parseLong(value);
            } catch (NumberFormatException e) {
                return null;
            }
        }
    },
    DOUBLE {
        @Override
        public boolean validate(String value) {
            if (value == null || value.isEmpty()) return false;
            try {
                Double.parseDouble(value);
                return true;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        @Override
        public Object normalize(String value) {
            try {
                return Double.parseDouble(value);
            } catch (NumberFormatException e) {
                return null;
            }
        }
    },
    BOOLEAN {
        @Override
        public boolean validate(String value) {
            if (value == null || value.isEmpty()) return false;
            String v = value.toLowerCase().trim();
            return v.equals("true") || v.equals("false") || v.equals("1") || v.equals("0") || v.equals("yes") || v.equals("no");
        }
        @Override
        public Object normalize(String value) {
            String v = value.toLowerCase().trim();
            return v.equals("true") || v.equals("1") || v.equals("yes");
        }
    },
    TIMESTAMP_ISO8601 {
        @Override
        public boolean validate(String value) {
            if (value == null || value.isEmpty()) return false;
            try {
                java.time.Instant.parse(value);
                return true;
            } catch (Exception e) {
                try {
                    java.time.ZonedDateTime.parse(value);
                    return true;
                } catch (Exception e2) {
                    return false;
                }
            }
        }
        @Override
        public Object normalize(String value) {
            try {
                return java.time.Instant.parse(value);
            } catch (Exception e) {
                try {
                    return java.time.ZonedDateTime.parse(value).toInstant();
                } catch (Exception e2) {
                    return null;
                }
            }
        }
    },
    TIMESTAMP_EPOCH_MS {
        @Override
        public boolean validate(String value) {
            return INTEGER.validate(value);
        }
        @Override
        public Object normalize(String value) {
            try {
                return java.time.Instant.ofEpochMilli(Long.parseLong(value));
            } catch (NumberFormatException e) {
                return null;
            }
        }
    };

    public abstract boolean validate(String value);

    public abstract Object normalize(String value);
}
