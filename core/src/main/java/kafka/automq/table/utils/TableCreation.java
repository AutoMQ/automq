/*
 * Copyright 2026, AutoMQ HK Limited.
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

package kafka.automq.table.utils;

import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Applies Table Topic creation settings consistently for workers and coordinators. */
public final class TableCreation {
    private static final Logger LOGGER = LoggerFactory.getLogger(TableCreation.class);

    private TableCreation() {
    }

    /** Creates the table or loads the winner of a concurrent create. */
    public static Table create(Catalog catalog, TableIdentifier tableId, Schema schema, PartitionSpec spec,
        String location, List<String> properties) {
        if (catalog instanceof SupportsNamespaces namespaces) {
            try {
                namespaces.loadNamespaceMetadata(tableId.namespace());
            } catch (NoSuchNamespaceException missingNamespace) {
                try {
                    namespaces.createNamespace(tableId.namespace());
                } catch (AlreadyExistsException concurrentCreate) {
                    LOGGER.info("Namespace {} already exists", tableId.namespace());
                }
            }
        }

        Map<String, String> options = new HashMap<>();
        if (properties != null) {
            for (String prop : properties) {
                int index = prop.indexOf('=');
                if (index > 0) {
                    options.put(prop.substring(0, index).trim(), prop.substring(index + 1).trim());
                }
            }
        }
        LOGGER.info("Table {} does not exist, create with schema={}, partition={}", tableId, schema, spec);
        try {
            if (StringUtils.isBlank(location)) {
                return catalog.createTable(tableId, schema, spec, options);
            }
            return catalog.createTable(tableId, schema, spec, location, options);
        } catch (AlreadyExistsException concurrentCreate) {
            return catalog.loadTable(tableId);
        }
    }
}
