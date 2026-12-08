/*
 * Copyright 2025, AutoMQ HK Limited.
 *
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package kafka.automq.table;

import org.apache.commons.lang3.StringUtils;

/**
 * Supported Iceberg catalog types and their table topic configuration values.
 */
public enum CatalogType {
    GLUE("glue"),
    NESSIE("nessie"),
    S3_TABLES("tablebucket"),
    HIVE("hive"),
    REST("rest");

    private final String configValue;

    CatalogType(String configValue) {
        this.configValue = configValue;
    }

    String configValue() {
        return configValue;
    }

    static CatalogType fromConfig(String configValue) {
        if (StringUtils.isBlank(configValue)) {
            return null;
        }
        for (CatalogType type : values()) {
            if (type.configValue.equals(configValue)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unsupported catalog type: " + configValue);
    }
}
