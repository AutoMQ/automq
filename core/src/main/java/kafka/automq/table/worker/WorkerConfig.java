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

import kafka.cluster.Partition;
import kafka.log.UnifiedLog;

import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.server.record.ErrorsTolerance;
import org.apache.kafka.server.record.TableTopicConvertType;
import org.apache.kafka.server.record.TableTopicSchemaType;
import org.apache.kafka.server.record.TableTopicTransformType;
import org.apache.kafka.storage.internals.log.LogConfig;

import java.util.List;

import static org.apache.kafka.server.common.automq.TableTopicConfigValidator.stringToList;

public class WorkerConfig {
    static final String COMMA_NO_PARENS_REGEX = ",(?![^()]*+\\))";

    private final UnifiedLog log;
    private LogConfig config;

    public WorkerConfig(Partition partition) {
        this.log = partition.log().get();
        this.config = log.config();
    }

    // for testing
    public WorkerConfig() {
        this.log = null;
    }

    public String namespace() {
        return config.tableTopicNamespace;
    }

    /**
     * Returns the explicit Iceberg table location for newly created tables.
     * A null or blank value delegates location selection to the Catalog.
     */
    public String location() {
        return config.tableTopicLocation;
    }

    /**
     * Returns whether output records include Kafka header, key, and metadata columns.
     */
    public boolean metadataColumnsEnabled() {
        return config.tableTopicMetadataColumnsEnabled;
    }

    public TableTopicSchemaType schemaType() {
        return config.tableTopicSchemaType;
    }

    public TableTopicConvertType valueConvertType() {
        return config.valueConvertType;
    }
    public TableTopicConvertType keyConvertType() {
        return config.keyConvertType;
    }

    public String valueSubject() {
        return config.getString(TopicConfig.AUTOMQ_TABLE_TOPIC_CONVERT_VALUE_BY_LATEST_SCHEMA_SUBJECT_CONFIG);
    }

    public String valueMessageFullName() {
        return config.getString(TopicConfig.AUTOMQ_TABLE_TOPIC_CONVERT_VALUE_BY_LATEST_SCHEMA_MESSAGE_FULL_NAME_CONFIG);
    }

    public String keySubject() {
        return config.getString(TopicConfig.AUTOMQ_TABLE_TOPIC_CONVERT_KEY_BY_LATEST_SCHEMA_SUBJECT_CONFIG);
    }

    public String keyMessageFullName() {
        return config.getString(TopicConfig.AUTOMQ_TABLE_TOPIC_CONVERT_KEY_BY_LATEST_SCHEMA_MESSAGE_FULL_NAME_CONFIG);
    }

    public TableTopicTransformType transformType() {
        return config.transformType;
    }


    public long incrementSyncThreshold() {
        return 32 * 1024 * 1024;
    }


    public int microSyncBatchSize() {
        return 32 * 1024 * 1024;
    }

    public List<String> idColumns() {
        String str = config.tableTopicIdColumns;
        return stringToList(str, COMMA_NO_PARENS_REGEX);
    }

    public String partitionByConfig() {
        return config.tableTopicPartitionBy;
    }

    public List<String> partitionBy() {
        String str = config.tableTopicPartitionBy;
        return stringToList(str, COMMA_NO_PARENS_REGEX);
    }

    public boolean upsertEnable() {
        return config.tableTopicUpsertEnable;
    }

    public String cdcField() {
        return config.tableTopicCdcField;
    }

    public ErrorsTolerance errorsTolerance() {
        return config.errorsTolerance;
    }

    public List<String> icebergAutoCreateProperties() {
        return config.tableTopicIcebergAutoCreateProperties;
    }

    LogConfig logConfig() {
        return config;
    }

    public void refresh() {
        this.config = log.config();
    }


}
