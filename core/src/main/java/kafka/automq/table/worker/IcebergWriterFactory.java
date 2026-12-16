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

package kafka.automq.table.worker;

import kafka.automq.table.CatalogType;
import kafka.automq.table.process.RecordProcessorFactory;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;

import java.util.function.BooleanSupplier;

public class IcebergWriterFactory implements WriterFactory {
    private final TableIdentifier tableIdentifier;
    private final IcebergTableManager icebergTableManager;
    private final RecordProcessorFactory recordProcessorFactory;
    private final WorkerConfig config;
    private final String topic;

    public IcebergWriterFactory(Catalog catalog, TableIdentifier tableIdentifier, RecordProcessorFactory recordProcessorFactory,
        WorkerConfig config, String topic, CatalogType catalogType) {
        this(catalog, tableIdentifier, recordProcessorFactory, config, topic, catalogType, () -> false);
    }

    IcebergWriterFactory(Catalog catalog, TableIdentifier tableIdentifier, RecordProcessorFactory recordProcessorFactory,
        WorkerConfig config, String topic, CatalogType catalogType, BooleanSupplier coordinatedCreation) {
        this.topic = topic;
        this.tableIdentifier = tableIdentifier;
        this.icebergTableManager = new IcebergTableManager(catalog, tableIdentifier, config, catalogType, coordinatedCreation);
        this.recordProcessorFactory = recordProcessorFactory;
        this.config = config;
    }

    @Override
    public IcebergWriter newWriter() {
        return new IcebergWriter(icebergTableManager,
            recordProcessorFactory.create(config, topic), config);
    }

    @Override
    public PartitionSpec partitionSpec() {
        return icebergTableManager.spec();
    }

    @Override
    public void reset() {
        icebergTableManager.reset();
    }

    @Override
    public boolean needsTableReplay() {
        return icebergTableManager.needsTableReplay();
    }

    @Override
    public void reloadTable() {
        icebergTableManager.reloadTable();
    }

    @Override
    public void completeTableReplay() {
        icebergTableManager.completeTableReplay();
    }
}
