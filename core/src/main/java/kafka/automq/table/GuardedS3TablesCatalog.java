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

package kafka.automq.table;

import org.apache.commons.lang3.StringUtils;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.aws.s3.S3FileIOProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.ValidationException;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.services.s3tables.S3TablesClient;
import software.amazon.awssdk.services.s3tables.model.ConflictException;
import software.amazon.awssdk.services.s3tables.model.CreateTableRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableMetadataLocationRequest;
import software.amazon.awssdk.services.s3tables.model.GetTableMetadataLocationResponse;
import software.amazon.awssdk.services.s3tables.model.NotFoundException;
import software.amazon.awssdk.services.s3tables.model.OpenTableFormat;
import software.amazon.awssdk.services.s3tables.model.UpdateTableMetadataLocationRequest;
import software.amazon.s3tables.iceberg.S3TablesCatalog;
import software.amazon.s3tables.iceberg.S3TablesCatalogConfiguration;
import software.amazon.s3tables.iceberg.S3TablesCatalogOperations;
import software.amazon.s3tables.iceberg.imports.FileIOTracker;

/**
 * Uses the S3 Tables adapter for reads and updates, and publishes initial metadata only against an empty metadata pointer.
 */
public class GuardedS3TablesCatalog extends S3TablesCatalog {
    private final S3TablesCatalogConfiguration configuration;
    private final FileIOTracker fileIOTracker = new FileIOTracker();
    private S3TablesClient client;
    private Map<String, String> options;
    private String warehouse;
    private Object hadoopConf;

    public GuardedS3TablesCatalog() {
        this(new S3TablesCatalogConfiguration());
    }

    private GuardedS3TablesCatalog(S3TablesCatalogConfiguration configuration) {
        super(configuration);
        this.configuration = configuration;
    }

    @Override
    public void initialize(String name, Map<String, String> properties, S3TablesClient client) {
        super.initialize(name, properties, client);
        Map<String, String> options = new HashMap<>(properties);
        options.putIfAbsent(S3FileIOProperties.DELETE_ENABLED, "false");
        this.options = Map.copyOf(options);
        this.client = client;
        this.warehouse = properties.get(CatalogProperties.WAREHOUSE_LOCATION);
    }

    @Override
    public void setConf(Object conf) {
        super.setConf(conf);
        this.hadoopConf = conf;
    }

    @Override
    protected TableOperations newTableOps(TableIdentifier identifier) {
        ValidationException.check(isValidIdentifier(identifier), "Invalid S3 Tables identifier: %s", identifier);
        TableOperations operations = new GuardedOperations(identifier);
        fileIOTracker.track(operations);
        return operations;
    }

    @Override
    protected String defaultWarehouseLocation(TableIdentifier identifier) {
        return getOrCreateShell(identifier, metadataRequest(identifier)).warehouseLocation();
    }

    private GetTableMetadataLocationRequest metadataRequest(TableIdentifier identifier) {
        return GetTableMetadataLocationRequest.builder()
            .tableBucketARN(warehouse).namespace(identifier.namespace().toString()).name(identifier.name()).build();
    }

    private GetTableMetadataLocationResponse getOrCreateShell(TableIdentifier identifier, GetTableMetadataLocationRequest request) {
        try {
            return client.getTableMetadataLocation(request);
        } catch (NotFoundException missingTable) {
            try {
                client.createTable(CreateTableRequest.builder()
                    .tableBucketARN(warehouse).namespace(identifier.namespace().toString()).name(identifier.name())
                    .format(OpenTableFormat.ICEBERG).build());
            } catch (ConflictException concurrentCreate) {
                // A concurrent creator allocated the warehouse. Read the metadata pointer and token from that table.
            }
            return client.getTableMetadataLocation(request);
        }
    }

    @Override
    public void close() throws IOException {
        try {
            fileIOTracker.close();
        } finally {
            super.close();
        }
    }

    private class GuardedOperations extends S3TablesCatalogOperations {
        private final TableIdentifier identifier;

        GuardedOperations(TableIdentifier identifier) {
            super(client, configuration, identifier.namespace().toString(), identifier.name(), warehouse, options, hadoopConf);
            this.identifier = identifier;
        }

        @Override
        public void doCommit(TableMetadata base, TableMetadata metadata) {
            if (base != null) {
                super.doCommit(base, metadata);
                return;
            }

            GetTableMetadataLocationRequest request = metadataRequest(identifier);
            GetTableMetadataLocationResponse observed = getOrCreateShell(identifier, request);
            requireEmpty(observed);
            ValidationException.check(StringUtils.isNotBlank(observed.versionToken()), "Missing version token for %s", identifier);
            String metadataLocation = writeNewMetadataIfRequired(true, metadata);
            try {
                // Use the token from the empty observation. A fresh token might belong to an initialized table.
                client.updateTableMetadataLocation(UpdateTableMetadataLocationRequest.builder()
                    .tableBucketARN(warehouse).namespace(request.namespace()).name(request.name())
                    .metadataLocation(metadataLocation).versionToken(observed.versionToken()).build());
            } catch (SdkClientException | ConflictException e) {
                requireEmpty(client.getTableMetadataLocation(request));
                throw e;
            } catch (AwsServiceException e) {
                if (e.statusCode() >= 500) {
                    requireEmpty(client.getTableMetadataLocation(request));
                }
                throw e;
            }
        }

        private void requireEmpty(GetTableMetadataLocationResponse observed) {
            if (StringUtils.isNotEmpty(observed.metadataLocation())) {
                throw new AlreadyExistsException("S3 Tables metadata is already initialized: %s", identifier);
            }
        }
    }
}
