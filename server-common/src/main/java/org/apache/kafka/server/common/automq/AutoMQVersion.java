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

package org.apache.kafka.server.common.automq;

import org.apache.kafka.server.common.FeatureVersion;
import org.apache.kafka.server.common.MetadataVersion;

import com.automq.stream.Version;

import java.util.Map;

public enum AutoMQVersion implements FeatureVersion {

    V0((short) 1, MetadataVersion.IBP_3_4_IV0),
    // Support reassignment v1: elect leader after partition open in the new broker
    // Support stream tags
    V1((short) 2, MetadataVersion.IBP_3_7_IV0),
    // Support composite object
    // Support object bucket index
    // Support huge cluster
    // Support node registration
    V2((short) 3, MetadataVersion.IBP_3_8_IV0),
    // Support zero zone v2
    V3((short) 4, MetadataVersion.IBP_3_9_IV0),
    // Support proxy-main dual mapping
    V4((short) 5, MetadataVersion.IBP_3_9_IV0),
    // Support KV namespace
    V5((short) 6, MetadataVersion.IBP_3_9_IV0),
    // Support fast partition reassignment
    // Support Infinite Storage Stream Archive
    // Support Avro-encoded ElasticLog metadata
    V6((short) 7, MetadataVersion.IBP_3_9_IV0),
    // Coordinate S3 Tables creation on the partition-0 leader
    V7((short) 8, MetadataVersion.IBP_3_9_IV0);

    public static final String FEATURE_NAME = "automq.version";
    public static final AutoMQVersion LATEST = V7;

    private final short level;
    private final Version s3streamVersion;
    private final MetadataVersion metadataVersion;

    AutoMQVersion(short level, MetadataVersion metadataVersion) {
        this.level = level;
        s3streamVersion = mapS3StreamVersion(level);
        this.metadataVersion = metadataVersion;
    }

    public static AutoMQVersion from(short level) {
        for (AutoMQVersion version : AutoMQVersion.values()) {
            if (version.level == level) {
                return version;
            }
        }
        if (level == 0) {
            // when the version is not set, we assume it is V0
            return V0;
        }
        throw new IllegalArgumentException("Unknown AutoMQVersion level: " + level);
    }

    public short featureLevel() {
        return level;
    }

    @Override
    public String featureName() {
        return FEATURE_NAME;
    }

    @Override
    public MetadataVersion bootstrapMetadataVersion() {
        return metadataVersion;
    }

    @Override
    public Map<String, Short> dependencies() {
        return Map.of();
    }

    public boolean isReassignmentV1Supported() {
        return isAtLeast(V1);
    }

    public boolean isStreamTagsSupported() {
        return isAtLeast(V1);
    }

    public boolean isTopicCleanupByControllerSupported() {
        return isAtLeast(V1);
    }

    public boolean isCompositeObjectSupported() {
        return isAtLeast(V2);
    }

    public boolean isObjectBucketsSupported() {
        return isAtLeast(V2);
    }

    public boolean isObjectAttributesSupported() {
        return isAtLeast(V2);
    }

    public boolean isHugeClusterSupported() {
        return isAtLeast(V2);
    }

    public boolean isNodeRegistrationSupported() {
        return isAtLeast(V2);
    }

    public boolean isZeroZoneV2Supported() {
        return isAtLeast(V3);
    }

    public boolean isDualMappingSupported() {
        return isAtLeast(V4);
    }

    public boolean isKVNamespaceSupported() {
        return isAtLeast(V5);
    }

    /**
     * Returns whether the finalized feature level supports fast partition reassignment metadata.
     */
    public boolean isFastPartitionReassignmentSupported() {
        return isAtLeast(V6);
    }

    /**
     * Returns whether the finalized feature level supports Stream Archive metadata and protocol.
     */
    public boolean isStreamArchiveSupported() {
        return isAtLeast(V6);
    }

    /**
     * Returns whether ElasticLog metadata may be written using the Avro envelope.
     */
    public boolean isElasticLogMetaAvroSupported() {
        return isAtLeast(V6);
    }

    /** Returns whether the cluster can coordinate S3 Tables creation on the partition-0 leader. */
    public boolean isCoordinatedS3TablesCreationSupported() {
        return isAtLeast(V7);
    }

    public short streamRecordVersion() {
        if (isReassignmentV1Supported()) {
            return 1;
        } else {
            return 0;
        }
    }

    public short objectRecordVersion() {
        if (isObjectAttributesSupported()) {
            return 1;
        } else {
            return 0;
        }
    }

    public short streamSetObjectRecordVersion() {
        if (isAtLeast(V2)) {
            return 1;
        } else {
            return 0;
        }
    }

    public short streamObjectRecordVersion() {
        if (isAtLeast(V2)) {
            return 1;
        } else {
            return 0;
        }
    }

    public short kvRecordVersion() {
        return isKVNamespaceSupported() ? (short) 1 : (short) 0;
    }

    public Version s3streamVersion() {
        return s3streamVersion;
    }

    public boolean isAtLeast(AutoMQVersion otherVersion) {
        return this.compareTo(otherVersion) >= 0;
    }

    private Version mapS3StreamVersion(short automqVersion) {
        return switch (automqVersion) {
            case 1, 2 -> Version.V0;
            case 3, 4, 5, 6 -> Version.V1;
            case 7, 8 -> Version.V2;
            default -> throw new IllegalArgumentException("Unknown AutoMQVersion level: " + automqVersion);
        };
    }


}
