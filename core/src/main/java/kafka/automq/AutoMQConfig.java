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

package kafka.automq;

import kafka.automq.zerozone.LocalWriteMode;
import kafka.server.KafkaConfig;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.common.utils.Utils;

import com.automq.stream.s3.ByteBufAllocPolicy;
import com.automq.stream.s3.network.NetworkBandwidthMode;
import com.automq.stream.s3.operator.BucketURI;

import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.apache.kafka.common.config.ConfigDef.Importance.HIGH;
import static org.apache.kafka.common.config.ConfigDef.Importance.LOW;
import static org.apache.kafka.common.config.ConfigDef.Importance.MEDIUM;
import static org.apache.kafka.common.config.ConfigDef.Range.atLeast;
import static org.apache.kafka.common.config.ConfigDef.Range.between;
import static org.apache.kafka.common.config.ConfigDef.Type.BOOLEAN;
import static org.apache.kafka.common.config.ConfigDef.Type.INT;
import static org.apache.kafka.common.config.ConfigDef.Type.LONG;
import static org.apache.kafka.common.config.ConfigDef.Type.PASSWORD;
import static org.apache.kafka.common.config.ConfigDef.Type.STRING;

public class AutoMQConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(AutoMQConfig.class);

    public static final String ELASTIC_STREAM_ENABLE_CONFIG = "elasticstream.enable";
    public static final String ELASTIC_STREAM_ENABLE_DOC = "Whether to enable AutoMQ, it has to be set to true";

    public static final String ELASTIC_STREAM_ENDPOINT_CONFIG = "elasticstream.endpoint";
    public static final String ELASTIC_STREAM_ENDPOINT_DOC = "Specifies the Elastic Stream endpoint";

    public static final String S3_DATA_BUCKETS_CONFIG = "s3.data.buckets";
    public static final String S3_DATA_BUCKETS_DOC = "The data buckets url with format 0@s3://$bucket?region=$region. \n" +
        "the full url format for s3 is 0@s3://$bucket?region=$region[&endpoint=$endpoint][&pathStyle=$enablePathStyle][&authType=$authType][&accessKey=$accessKey][&secretKey=$secretKey][&checksumAlgorithm=$checksumAlgorithm][&serverSideEncryption=$serverSideEncryption]" +
        "- pathStyle: true|false. The object storage access path style. When using MinIO, it should be set to true.\n" +
        "- authType: instance|static. When set to instance, it will use instance profile to auth. When set to static, it will get accessKey and secretKey from the url or from system environment KAFKA_S3_ACCESS_KEY/KAFKA_S3_SECRET_KEY.\n" +
        "- serverSideEncryption: AES256|aws:kms|aws:kms:dsse. Optional S3 server-side encryption sent on object writes, copies, and multipart uploads. When unset, the bucket default encryption applies.";

    public static final String S3_OPS_BUCKETS_CONFIG = "s3.ops.buckets";
    public static final String S3_OPS_BUCKETS_DOC = "With the same format as s3.data.buckets";

    public static final String S3_WAL_PATH_CONFIG = "s3.wal.path";
    private static final String WAL_VERSION_DOC = " The object WAL URI option version selects the key layout:"
        + " version=0 (default) writes legacy keys; version=1 writes keys across 256 fixed shards to distribute S3 requests."
        + " Both versions read both layouts, preferring the configured layout and falling back only on object-not-found."
        + " To upgrade, first upgrade all nodes to a release that reads both layouts, leaving version=0."
        + " Then set version=1 on the WAL bucket URIs and roll out the configuration with broker restarts."
        + " Mixed versions are supported during this configuration rollout; completing the software upgrade first is the operator's responsibility."
        + " After any version=1 objects have been written, binary rollback must stay on a release that reads both layouts;"
        + " setting version=0 only changes new writes. Existing objects are removed by normal trimming.";
    public static final String S3_WAL_PATH_DOC = "The WAL path for AutoMQ, The format is '0@s3://$bucket?region=$region[&batchInterval=250][&maxBytesInBatch=8388608][&version=0]'."
        + WAL_VERSION_DOC;

    public static final String S3_WAL_CACHE_SIZE_CONFIG = "s3.wal.cache.size";
    public static final String S3_WAL_CACHE_SIZE_DOC = "The WAL (Write-Ahead Log) cache is a FIFO (First In, First Out) queue that contains data that has not yet been uploaded to object storage, as well as data that has been uploaded but not yet evicted from the cache." +
        "When the data in the cache that has not been uploaded fills the entire capacity, the storage will backpressure subsequent requests until the data upload is completed." +
        "It will be set to a reasonable value according to memory by default.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_PATH_CONFIG = "s3.snapshot.read.cache.disk.path";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_PATH_DOC = "Dedicated disposable backing file for snapshot disk caching. Existing contents are replaced on startup.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_SIZE_CONFIG = "s3.snapshot.read.cache.disk.size";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_SIZE_DOC = "Snapshot disk-cache capacity in bytes. Zero disables it; requires snapshot reading and a dedicated path.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_MAX_ENTRIES_CONFIG = "s3.snapshot.read.cache.disk.max.entries";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_MAX_ENTRIES_DOC = "Maximum number of snapshot disk batches indexed in heap memory.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_THREADS_CONFIG = "s3.snapshot.read.cache.disk.threads";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_THREADS_DOC = "Dedicated snapshot disk-cache I/O workers.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_QUEUE_CAPACITY_CONFIG = "s3.snapshot.read.cache.disk.queue.capacity";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_QUEUE_CAPACITY_DOC = "Maximum queued snapshot disk-cache tasks; running tasks are additional.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_MAX_PENDING_BYTES_CONFIG = "s3.snapshot.read.cache.disk.max.pending.bytes";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_MAX_PENDING_BYTES_DOC = "Maximum encoded bytes reserved by queued and running disk reads and writes. Queued writes hold private copies of their batches.";

    public static final String S3_SNAPSHOT_READ_CACHE_DISK_READ_TIMEOUT_MS_CONFIG = "s3.snapshot.read.cache.disk.read.timeout.ms";
    public static final String S3_SNAPSHOT_READ_CACHE_DISK_READ_TIMEOUT_MS_DOC = "Maximum snapshot disk-phase wait in milliseconds before falling back to the RAM lookup and block cache.";

    public static final String S3_WAL_UPLOAD_THRESHOLD_CONFIG = "s3.wal.upload.threshold";
    public static final String S3_WAL_UPLOAD_THRESHOLD_DOC = "The threshold at which WAL triggers upload to object storage. The configuration value needs to be less than s3.wal.cache.size. The larger the configuration value, the higher the data aggregation and the lower the cost of metadata storage.";

    public static final String S3_WAL_UPLOAD_INTERVAL_MS_CONFIG = "s3.wal.upload.interval.ms";
    public static final String S3_WAL_UPLOAD_INTERVAL_MS_DOC = "The interval at which WAL triggers upload to object storage. -1 means only upload by size trigger";
    public static final long S3_WAL_UPLOAD_INTERVAL_MS_DEFAULT = 60000L;

    public static final String S3_STREAM_SPLIT_SIZE_CONFIG = "s3.stream.object.split.size";
    public static final String S3_STREAM_SPLIT_SIZE_DOC = "The S3 stream object split size threshold when upload delta WAL or compact stream set object.";

    public static final String S3_OBJECT_BLOCK_SIZE_CONFIG = "s3.object.block.size";
    public static final String S3_OBJECT_BLOCK_SIZE_DOC = "The S3 object compressed block size threshold.";

    public static final String S3_OBJECT_PART_SIZE_CONFIG = "s3.object.part.size";
    public static final String S3_OBJECT_PART_SIZE_DOC = "The S3 object multi-part upload part size threshold.";

    public static final String S3_BLOCK_CACHE_SIZE_CONFIG = "s3.block.cache.size";
    public static final String S3_BLOCK_CACHE_SIZE_DOC = "s3.block.cache.size is the size of the block cache. The block cache is used to cache cold data read from object storage. ";

    public static final String S3_STREAM_ALLOCATOR_POLICY_CONFIG = "s3.stream.allocator.policy";
    public static final String S3_STREAM_ALLOCATOR_POLICY_DOC = "The S3 stream memory allocator policy, supported value: " + ByteBufAllocPolicy.values() + ".\n" +
        "Please note that when configured to use DIRECT memory, it is necessary to modify the heap size (e.g., -Xmx) and the direct memory size (e.g., -XX:MaxDirectMemorySize) in the vm options." +
        " You can set them through the environment variable KAFKA_HEAP_OPTS.";

    public static final String S3_STREAM_OBJECT_COMPACTION_INTERVAL_MINUTES_CONFIG = "s3.stream.object.compaction.interval.minutes";
    public static final String S3_STREAM_OBJECT_COMPACTION_INTERVAL_MINUTES_DOC = "Interpublic static final String period for stream object compaction. The larger the interval, the lower the cost of API calls, but it increases the scale of metadata storage.";

    public static final String S3_STREAM_OBJECT_COMPACTION_MAX_SIZE_BYTES_CONFIG = "s3.stream.object.compaction.max.size.bytes";
    public static final String S3_STREAM_OBJECT_COMPACTION_MAX_SIZE_BYTES_DOC = "The maximum size of the object that Stream object compaction allows to synthesize. The larger this value, the higher the cost of API calls, but the smaller the scale of metadata storage.";

    public static final String S3_CONTROLLER_REQUEST_RETRY_MAX_COUNT_CONFIG = "s3.controller.request.retry.max.count";
    public static final String S3_CONTROLLER_REQUEST_RETRY_MAX_COUNT_DOC = "The S3 controller request retry max count.";

    public static final String S3_CONTROLLER_REQUEST_RETRY_BASE_DELAY_MS_CONFIG = "s3.controller.request.retry.base.delay.ms";
    public static final String S3_CONTROLLER_REQUEST_RETRY_BASE_DELAY_MS_DOC = "The S3 controller request retry base delay in milliseconds.";

    public static final String S3_STREAM_SET_OBJECT_COMPACTION_INTERVAL_CONFIG = "s3.stream.set.object.compaction.interval.minutes";
    public static final String S3_STREAM_SET_OBJECT_COMPACTION_INTERVAL_DOC = "Set the interpublic static final String for Stream object compaction. The smaller this value, the smaller the scale of metadata storage, and the earlier the data can become compact. " +
        "However, the number of compactions that the final generated stream object goes through will increase.";
    public static final int S3_STREAM_SET_OBJECT_COMPACTION_INTERVAL = 5; // 5min

    public static final String S3_STREAM_SET_OBJECT_COMPACTION_CACHE_SIZE_CONFIG = "s3.stream.set.object.compaction.cache.size";
    public static final String S3_STREAM_SET_OBJECT_COMPACTION_CACHE_SIZE_DOC = "The size of memory is available during the Stream object compaction process. The larger this value, the lower the cost of API calls.";
    public static final long S3_STREAM_SET_OBJECT_COMPACTION_CACHE_SIZE = 200 * 1024 * 1024; // 200MB

    public static final String S3_STREAM_SET_OBJECT_COMPACTION_STREAM_SPLIT_SIZE_CONFIG = "s3.stream.set.object.compaction.stream.split.size";
    public static final String S3_STREAM_SET_OBJECT_COMPACTION_STREAM_SPLIT_SIZE_DOC = "During the Stream object compaction process, if the amount of data in a single stream exceeds this threshold, the data of this stream will be directly split and written into a single stream object. " +
        "The smaller this value, the earlier the data can be split from the stream set object, the lower the subsequent API call cost for stream object compaction, but the higher the API call cost for splitting.";
    public static final long S3_STREAM_SET_OBJECT_COMPACTION_STREAM_SPLIT_SIZE = 8 * 1024 * 1024; // 8MB

    public static final String S3_STREAM_SET_OBJECT_COMPACTION_FORCE_SPLIT_MINUTES_CONFIG = "s3.stream.set.object.compaction.force.split.minutes";
    public static final String S3_STREAM_SET_OBJECT_COMPACTION_FORCE_SPLIT_MINUTES_DOC = "The stream set object compaction force split period in minutes.";
    public static final int S3_STREAM_SET_OBJECT_COMPACTION_FORCE_SPLIT_MINUTES = 120; // 120min

    public static final String S3_STREAM_SET_OBJECT_COMPACTION_MAX_OBJECT_NUM_CONFIG = "s3.stream.set.object.compaction.max.num";
    public static final String S3_STREAM_SET_OBJECT_COMPACTION_MAX_OBJECT_NUM_DOC = "The maximum number of stream set objects to be compact at one time.";
    public static final int S3_STREAM_SET_OBJECT_COMPACTION_MAX_OBJECT_NUM = 500;

    public static final String S3_MAX_STREAM_NUM_PER_STREAM_SET_OBJECT_CONFIG = "s3.max.stream.num.per.stream.set.object";
    public static final String S3_MAX_STREAM_NUM_PER_STREAM_SET_OBJECT_DOC = "The maximum number of streams allowed in single stream set object";
    public static final int S3_MAX_STREAM_NUM_PER_STREAM_SET_OBJECT = 20000;

    public static final String S3_MAX_STREAM_OBJECT_NUM_PER_COMMIT_CONFIG = "s3.max.stream.object.num.per.commit";
    public static final String S3_MAX_STREAM_OBJECT_NUM_PER_COMMIT_DOC = "The maximum number of stream objects in single commit request";
    public static final int S3_MAX_STREAM_OBJECT_NUM_PER_COMMIT = 10000;

    public static final String S3_MOCK_ENABLE_CONFIG = "s3.mock.enable";
    public static final String S3_MOCK_ENABLE_DOC = "The S3 mock enable flag, replace all S3 related module with memory-mocked implement.";

    public static final String S3_OBJECT_DELETION_MINUTES_CONFIG = "s3.object.delete.retention.minutes";
    public static final String S3_OBJECT_DELETION_MINUTES_DOC = "The marked-for-deletion S3 object retention time in minutes, default is 10 minutes (600s).";
    public static final long S3_OBJECT_DELETE_RETENTION_MINUTES = 1; // 1min

    public static final String S3_OBJECT_LOG_ENABLE_CONFIG = "s3.object.log.enable";
    public static final String S3_OBJECT_LOG_ENABLE_DOC = "Whether to enable S3 object trace log.";

    public static final String S3_NETWORK_BASELINE_BANDWIDTH_CONFIG = "s3.network.baseline.bandwidth";
    public static final String S3_NETWORK_BASELINE_BANDWIDTH_DOC = "The total available bandwidth for object storage requests. This is used to prevent stream set object compaction and catch-up read from monopolizing normal read and write traffic. Produce and Consume will also separately consume traffic in and traffic out. " +
        "For example, suppose this value is set to 100MB/s, and the normal read and write traffic is 80MB/s, then the available traffic for stream set object compaction is 20MB/s.";
    public static final long S3_NETWORK_BASELINE_BANDWIDTH = 1024 * 1024 * 1024; // 1GBps

    public static final String S3_NETWORK_BANDWIDTH_MODE_CONFIG = "s3.network.bandwidth.mode";
    public static final String S3_NETWORK_BANDWIDTH_MODE_DOC = "The network bandwidth limiting mode. Valid values are separate and shared. " +
        "In separate mode, inbound and outbound traffic use independent bandwidth buckets. In shared mode, inbound and outbound traffic share one bandwidth bucket.";

    public static final String S3_NETWORK_REFILL_PERIOD_MS_CONFIG = "s3.network.refill.period.ms";
    public static final String S3_NETWORK_REFILL_PERIOD_MS_DOC = "The network bandwidth token refill period in milliseconds.";
    public static final int S3_REFILL_PERIOD_MS = 10; // 10ms

    public static final String S3_TELEMETRY_METRICS_EXPORTER_URI_CONFIG = "s3.telemetry.metrics.exporter.uri";
    public static final String S3_TELEMETRY_METRICS_EXPORTER_URI_DOC = "The metrics exporter uri, format: $type://?$param1=$value1&$param2=$value2. " +
        "Valid types: prometheus, otlp, ops. Multiple URIs of different types can be configured together with comma as separator. " +
        "URI format for type prometheus: prometheus://?host=$hostname&port=$port" +
        " - host: the host address of the built-in Prometheus HTTP server that used to expose the OTel metrics. Default: localhost" +
        " - port: the port number of the built-in Prometheus HTTP server that used to expose the OTel metrics. Default: 9090" +
        "URI format for type otlp: otlp://?endpoint=$endpoint&protocol=$protocol&compression=$compression" +
        " - endpoint: the endpoint to push metrics to, e.g. http://localhost:4317" +
        " - protocol: the protocol to use when exporting metrics to endpoint, valid values: grpc, http. Default: grpc" +
        " - compression: compression type, value values: gzip, none. Default: none";

    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_TYPE_CONFIG =
        "s3.telemetry.metrics.prometheus.auth.type";
    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_TYPE_DOC =
        "Authentication type for the built-in Prometheus metrics endpoint. Valid values: none, basic.";
    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_TYPE_DEFAULT = "none";

    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_USERNAME_CONFIG =
        "s3.telemetry.metrics.prometheus.auth.username";
    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_USERNAME_DOC =
        "Username used for Basic authentication on the built-in Prometheus metrics endpoint.";

    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_PASSWORD_CONFIG =
        "s3.telemetry.metrics.prometheus.auth.password";
    public static final String S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_PASSWORD_DOC =
        "Password used for Basic authentication on the built-in Prometheus metrics endpoint.";

    public static final String S3_TELEMETRY_EXPORTER_REPORT_INTERVAL_MS_CONFIG = "s3.telemetry.exporter.report.interval.ms";
    public static final String S3_TELEMETRY_EXPORTER_REPORT_INTERVAL_MS_DOC = "This configuration controls how often the metrics should be exported.";
    public static final int S3_METRICS_EXPORTER_REPORT_INTERVAL_MS = 30000; // 30s

    public static final String S3_TELEMETRY_METRICS_LEVEL_CONFIG = "s3.telemetry.metrics.level";
    public static final String S3_TELEMETRY_METRICS_LEVEL_DOC = "The metrics level that will be used on recording metrics. The \"INFO\" level includes most of the metrics that users should care about, for example throughput and latency of common stream operations. " +
        "The \"DEBUG\" level includes detailed metrics that would help with diagnosis, for example latency of different stages when writing to underlying block device.";

    public static final String S3_TELEMETRY_METRICS_BASE_LABELS_CONFIG = "s3.telemetry.metrics.base.labels";
    public static final String S3_TELEMETRY_METRICS_BASE_LABELS_DOC = "The base labels that will be added to all metrics. The format is key1=value1,key2=value2.";

    public static final String CLUSTER_ID_CONFIG = "cluster.id";
    public static final String CLUSTER_ID_DOC = "If the cluster.id is set, Kafka will auto format the storage.";

    public static final String S3_BACK_PRESSURE_ENABLED_CONFIG = "automq.backpressure.enabled";
    public static final String S3_BACK_PRESSURE_ENABLED_DOC = "Whether back pressure is enabled";
    public static final boolean S3_BACK_PRESSURE_ENABLED_DEFAULT = true;

    public static final String S3_BACK_PRESSURE_COOLDOWN_MS_CONFIG = "automq.backpressure.cooldown.ms";
    public static final String S3_BACK_PRESSURE_COOLDOWN_MS_DOC = "The cooldown time in milliseconds to wait between two regulator actions";
    public static final long S3_BACK_PRESSURE_COOLDOWN_MS_DEFAULT = TimeUnit.SECONDS.toMillis(15);

    public static final String RETRY_STORM_BACKOFF_ENABLED_CONFIG = "automq.retry.storm.backoff.enabled";
    public static final String RETRY_STORM_BACKOFF_ENABLED_DOC = "Whether retry storm delayed response backoff is enabled";
    public static final boolean RETRY_STORM_BACKOFF_ENABLED_DEFAULT = false;

    public static final String KAFKA_GO_METADATA_COMPATIBILITY_ENABLED_CONFIG =
        "automq.kafka-go.metadata.compatibility.enabled";
    public static final String KAFKA_GO_METADATA_COMPATIBILITY_ENABLED_DOC =
        "Whether kafka-go Metadata compatibility mode is enabled";
    public static final boolean KAFKA_GO_METADATA_COMPATIBILITY_ENABLED_DEFAULT = true;

    public static final String RETRY_STORM_BACKOFF_MAX_DELAY_MS_CONFIG = "automq.retry.storm.backoff.max.delay.ms";
    public static final String RETRY_STORM_BACKOFF_MAX_DELAY_MS_DOC = "The maximum retry storm delayed response time in milliseconds, from 0 to 10000";
    public static final long RETRY_STORM_BACKOFF_MAX_DELAY_MS_DEFAULT = 1000L;
    public static final long RETRY_STORM_BACKOFF_MAX_DELAY_MS_MAX = TimeUnit.SECONDS.toMillis(10);

    public static final String TABLE_TOPIC_SCHEMA_REGISTRY_URL_CONFIG = "automq.table.topic.schema.registry.url";
    private static final String TABLE_TOPIC_SCHEMA_REGISTRY_URL_DOC = "The schema registry url for table topic";
    public static final String TABLE_TOPIC_SCHEMA_REGISTRY_CONFIG_PREFIX = "automq.table.topic.schema.registry.config.";
    public static final String TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_CONFIG = "automq.table.topic.producer.max.request.size";
    private static final int TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_DEFAULT = 20 * 1024 * 1024;
    private static final String TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_DOC =
        "The internal Table Topic producer's maximum request size in bytes. Changes require a broker restart. "
            + "The internal topics' max.message.bytes setting applies independently.";

    public static final String ZONE_ROUTER_CHANNELS_CONFIG = "automq.zonerouter.channels";
    public static final String ZONE_ROUTER_CHANNELS_DOC = "The object storage buckets used by the cross zone router. Separate multiple bucket URIs with commas and use unique, stable bucket IDs."
        + " The format is '0@s3://$bucket?region=$region[&batchInterval=250][&maxBytesInBatch=8388608][&mode=rw][&version=0]'."
        + " Use mode=r to keep a bucket readable without sending new writes to it. All buckets with mode=rw participate in writes. The first bucket sets maxBytesInBatch and batchInterval (milliseconds) for router batching."
        + " The mode option controls bucket write eligibility independently of the WAL layout version."
        + WAL_VERSION_DOC;
    public static final String ZONE_ROUTER_READER_CACHE_ENABLED_CONFIG = "automq.zonerouter.reader.cache.enabled";
    public static final String ZONE_ROUTER_READER_CACHE_ENABLED_DOC = "Whether RouterWAL readers cache whole objects across produce and replay reads. "
        + "When disabled, readers use uncached range reads. Changes require a broker restart.";
    public static final String ZONE_ROUTER_REMOTE_IDLE_LINGER_US_CONFIG = "automq.zonerouter.remote.idle.linger.us";
    public static final int ZONE_ROUTER_REMOTE_IDLE_LINGER_US_DEFAULT = 1000;
    public static final String ZONE_ROUTER_REMOTE_IDLE_LINGER_US_DOC = "Fallback idle linger in microseconds for remote router request batches. A flush notification may send a batch earlier. Changes require a broker restart.";
    public static final String ZONE_ROUTER_REMOTE_MAX_LINGER_US_CONFIG = "automq.zonerouter.remote.max.linger.us";
    public static final int ZONE_ROUTER_REMOTE_MAX_LINGER_US_DEFAULT = 30000;
    public static final String ZONE_ROUTER_REMOTE_MAX_LINGER_US_DOC = "Fallback maximum linger in microseconds for remote router request batches. A flush notification may send a batch earlier. Changes require a broker restart.";
    public static final String ZONE_ROUTER_LOCAL_WRITE_MODE_CONFIG = "automq.zonerouter.local.write.mode";
    public static final String ZONE_ROUTER_LOCAL_WRITE_MODE_DOC = "The persistence path for ZeroZone writes whose target Partition is on the current Broker. "
        + "In router_channel mode, local records are written to RouterChannel before the Partition stores a LinkRecord. "
        + "In direct mode, local records are written directly to the Partition. Forwarded records always use RouterChannel.";

    // Deprecated config start
    public static final String S3_ENDPOINT_CONFIG = "s3.endpoint";
    public static final String S3_ENDPOINT_DOC = "[DEPRECATED]please use s3.data.buckets. The object storage endpoint, ex. <code>https://s3.us-east-1.amazonaws.com</code>.";

    public static final String S3_REGION_CONFIG = "s3.region";
    public static final String S3_REGION_DOC = "[DEPRECATED]please use s3.data.buckets. The object storage region, ex. <code>us-east-1</code>.";

    public static final String S3_PATH_STYLE_CONFIG = "s3.path.style";
    public static final String S3_PATH_STYLE_DOC = "[DEPRECATED]please use s3.data.buckets. The object storage access path style. When using MinIO, it should be set to true.";

    public static final String S3_BUCKET_CONFIG = "s3.bucket";
    public static final String S3_BUCKET_DOC = "[DEPRECATED]please use s3.data.buckets. The object storage bucket.";

    public static final String S3_OPS_BUCKET_CONFIG = "s3.ops.bucket";
    public static final String S3_OPS_BUCKET_DOC = "[DEPRECATED]please use s3.ops.buckets. The object storage ops bucket.";

    public static final String S3_WAL_CAPACITY_CONFIG = "s3.wal.capacity";
    public static final String S3_WAL_CAPACITY_DOC = "[DEPRECATED]please use s3.wal.path. The size of the local WAL for AutoMQ. This determines the maximum amount of data that can be written to the buffer before data is uploaded to object storage." +
        "A larger capacity can tolerate more write jitter in object storage.";

    public static final String S3_WAL_THREAD_CONFIG = "s3.wal.thread";
    public static final String S3_WAL_THREAD_DOC = "[DEPRECATED]please use s3.wal.path. The IO thread count for S3 WAL.";

    public static final String S3_WAL_IOPS_CONFIG = "s3.wal.iops";
    public static final String S3_WAL_IOPS_DOC = "[DEPRECATED]please use s3.wal.path. The max iops for S3 WAL.";

    public static final String S3_METRICS_ENABLE_CONFIG = "s3.telemetry.metrics.enable";
    public static final String S3_METRICS_ENABLE_DOC = "[DEPRECATED] use s3.metrics.uri instead.";

    public static final String S3_TELEMETRY_EXPORTER_OTLP_ENDPOINT_CONFIG = "s3.telemetry.exporter.otlp.endpoint";
    public static final String S3_TELEMETRY_EXPORTER_OTLP_ENDPOINT_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead";

    public static final String S3_TELEMETRY_EXPORTER_OTLP_PROTOCOL_CONFIG = "s3.telemetry.exporter.otlp.protocol";
    public static final String S3_TELEMETRY_EXPORTER_OTLP_PROTOCOL_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead. The protocol to use when using OTLP exporter.";
    public static final String S3_EXPORTER_OTLPPROTOCOL = "grpc";

    public static final String S3_TELEMETRY_EXPORTER_OTLP_COMPRESSION_ENABLE_CONFIG = "s3.telemetry.exporter.otlp.compression.enable";
    public static final String S3_TELEMETRY_EXPORTER_OTLP_COMPRESSION_ENABLE_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead. Whether to enable compression for OTLP exporter, valid only when use http protocol.";

    public static final String S3_TELEMETRY_METRICS_EXPORTER_TYPE_CONFIG = "s3.telemetry.metrics.exporter.type";
    public static final String S3_TELEMETRY_METRICS_EXPORTER_TYPE_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead. The list of metrics exporter types that should be used. The \"otlp\" type will export metrics to backend service with OTLP protocol. The \"prometheus\" type will start a built-in HTTP server that allows Prometheus backend scrape metrics from it.";

    public static final String S3_METRICS_EXPORTER_PROM_HOST_CONFIG = "s3.metrics.exporter.prom.host";
    public static final String S3_METRICS_EXPORTER_PROM_HOST_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead. The host address of the built-in Prometheus HTTP server that used to expose the OTel metrics.";

    public static final String S3_METRICS_EXPORTER_PROM_PORT_CONFIG = "s3.metrics.exporter.prom.port";
    public static final String S3_METRICS_EXPORTER_PROM_PORT_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead. The port number of the built-in Prometheus HTTP server that used to expose the OTel metrics.";

    public static final String S3_TELEMETRY_OPS_ENABLED_CONFIG = "s3.telemetry.ops.enabled";
    public static final String S3_TELEMETRY_OPS_ENABLED_DOC = "[DEPRECATED] use s3.telemetry.metrics.uri instead.";

    private static final String TELEMETRY_EXPORTER_TYPE_OTLP = "otlp";
    private static final String TELEMETRY_EXPORTER_TYPE_PROMETHEUS = "prometheus";
    private static final String TELEMETRY_EXPORTER_TYPE_OPS = "ops";
    public static final String URI_DELIMITER = "://?";

    // Deprecated config end

    public static void define(ConfigDef configDef) {
        configDef.define(AutoMQConfig.ELASTIC_STREAM_ENABLE_CONFIG, BOOLEAN, false, HIGH, AutoMQConfig.ELASTIC_STREAM_ENABLE_DOC)
            .define(AutoMQConfig.ELASTIC_STREAM_ENDPOINT_CONFIG, STRING, "s3://", HIGH, AutoMQConfig.ELASTIC_STREAM_ENDPOINT_DOC)
            .define(AutoMQConfig.S3_DATA_BUCKETS_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_DATA_BUCKETS_DOC)
            .define(AutoMQConfig.S3_OPS_BUCKETS_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_OPS_BUCKETS_DOC)
            .define(AutoMQConfig.S3_WAL_PATH_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_WAL_PATH_DOC)
            .define(AutoMQConfig.S3_WAL_CACHE_SIZE_CONFIG, LONG, -1L, MEDIUM, AutoMQConfig.S3_WAL_CACHE_SIZE_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_PATH_CONFIG, STRING, "", MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_PATH_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_SIZE_CONFIG, LONG, 0L, atLeast(0), MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_SIZE_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_MAX_ENTRIES_CONFIG, INT, 1000000, atLeast(1), MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_MAX_ENTRIES_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_THREADS_CONFIG, INT, 2, atLeast(1), MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_THREADS_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_QUEUE_CAPACITY_CONFIG, INT, 1024, atLeast(1), MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_QUEUE_CAPACITY_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_MAX_PENDING_BYTES_CONFIG, LONG, 64L * 1024 * 1024, atLeast(1), MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_MAX_PENDING_BYTES_DOC)
            .define(AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_READ_TIMEOUT_MS_CONFIG, LONG, 100L, atLeast(1), MEDIUM, AutoMQConfig.S3_SNAPSHOT_READ_CACHE_DISK_READ_TIMEOUT_MS_DOC)
            .define(AutoMQConfig.S3_WAL_UPLOAD_THRESHOLD_CONFIG, LONG, -1L, MEDIUM, AutoMQConfig.S3_WAL_UPLOAD_THRESHOLD_DOC)
            .define(AutoMQConfig.S3_WAL_UPLOAD_INTERVAL_MS_CONFIG, LONG, S3_WAL_UPLOAD_INTERVAL_MS_DEFAULT, LOW, AutoMQConfig.S3_WAL_UPLOAD_INTERVAL_MS_DOC)
            .define(AutoMQConfig.S3_STREAM_SPLIT_SIZE_CONFIG, INT, 8388608, MEDIUM, AutoMQConfig.S3_STREAM_SPLIT_SIZE_DOC)
            .define(AutoMQConfig.S3_OBJECT_BLOCK_SIZE_CONFIG, INT, 524288, MEDIUM, AutoMQConfig.S3_OBJECT_BLOCK_SIZE_DOC)
            .define(AutoMQConfig.S3_OBJECT_PART_SIZE_CONFIG, INT, 16777216, MEDIUM, AutoMQConfig.S3_OBJECT_PART_SIZE_DOC)
            .define(AutoMQConfig.S3_BLOCK_CACHE_SIZE_CONFIG, LONG, -1L, MEDIUM, AutoMQConfig.S3_BLOCK_CACHE_SIZE_DOC)
            .define(AutoMQConfig.S3_STREAM_ALLOCATOR_POLICY_CONFIG, STRING, ByteBufAllocPolicy.POOLED_HEAP.name(), MEDIUM, AutoMQConfig.S3_STREAM_ALLOCATOR_POLICY_DOC)
            .define(AutoMQConfig.S3_STREAM_OBJECT_COMPACTION_INTERVAL_MINUTES_CONFIG, INT, 30, MEDIUM, AutoMQConfig.S3_STREAM_OBJECT_COMPACTION_INTERVAL_MINUTES_DOC)
            .define(AutoMQConfig.S3_STREAM_OBJECT_COMPACTION_MAX_SIZE_BYTES_CONFIG, LONG, 10737418240L, MEDIUM, AutoMQConfig.S3_STREAM_OBJECT_COMPACTION_MAX_SIZE_BYTES_DOC)
            .define(AutoMQConfig.S3_CONTROLLER_REQUEST_RETRY_MAX_COUNT_CONFIG, INT, Integer.MAX_VALUE, MEDIUM, AutoMQConfig.S3_CONTROLLER_REQUEST_RETRY_MAX_COUNT_DOC)
            .define(AutoMQConfig.S3_CONTROLLER_REQUEST_RETRY_BASE_DELAY_MS_CONFIG, LONG, 500, MEDIUM, AutoMQConfig.S3_CONTROLLER_REQUEST_RETRY_BASE_DELAY_MS_DOC)
            .define(AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_INTERVAL_CONFIG, INT, S3_STREAM_SET_OBJECT_COMPACTION_INTERVAL, MEDIUM, AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_INTERVAL_DOC)
            .define(AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_CACHE_SIZE_CONFIG, LONG, S3_STREAM_SET_OBJECT_COMPACTION_CACHE_SIZE, MEDIUM, AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_CACHE_SIZE_DOC)
            .define(AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_STREAM_SPLIT_SIZE_CONFIG, LONG, S3_STREAM_SET_OBJECT_COMPACTION_STREAM_SPLIT_SIZE, MEDIUM, AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_STREAM_SPLIT_SIZE_DOC)
            .define(AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_FORCE_SPLIT_MINUTES_CONFIG, INT, S3_STREAM_SET_OBJECT_COMPACTION_FORCE_SPLIT_MINUTES, MEDIUM, AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_FORCE_SPLIT_MINUTES_DOC)
            .define(AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_MAX_OBJECT_NUM_CONFIG, INT, S3_STREAM_SET_OBJECT_COMPACTION_MAX_OBJECT_NUM, MEDIUM, AutoMQConfig.S3_STREAM_SET_OBJECT_COMPACTION_MAX_OBJECT_NUM_DOC)
            .define(AutoMQConfig.S3_MAX_STREAM_NUM_PER_STREAM_SET_OBJECT_CONFIG, INT, S3_MAX_STREAM_NUM_PER_STREAM_SET_OBJECT, MEDIUM, AutoMQConfig.S3_MAX_STREAM_NUM_PER_STREAM_SET_OBJECT_DOC)
            .define(AutoMQConfig.S3_MAX_STREAM_OBJECT_NUM_PER_COMMIT_CONFIG, INT, S3_MAX_STREAM_OBJECT_NUM_PER_COMMIT, MEDIUM, AutoMQConfig.S3_MAX_STREAM_OBJECT_NUM_PER_COMMIT_DOC)
            .define(AutoMQConfig.S3_MOCK_ENABLE_CONFIG, BOOLEAN, false, LOW, AutoMQConfig.S3_MOCK_ENABLE_DOC)
            .define(AutoMQConfig.S3_OBJECT_DELETION_MINUTES_CONFIG, LONG, S3_OBJECT_DELETE_RETENTION_MINUTES, MEDIUM, AutoMQConfig.S3_OBJECT_DELETION_MINUTES_DOC)
            .define(AutoMQConfig.S3_NETWORK_BASELINE_BANDWIDTH_CONFIG, LONG, S3_NETWORK_BASELINE_BANDWIDTH, MEDIUM, AutoMQConfig.S3_NETWORK_BASELINE_BANDWIDTH_DOC)
            .define(AutoMQConfig.S3_NETWORK_BANDWIDTH_MODE_CONFIG, STRING, NetworkBandwidthMode.SEPARATE.getName(),
                ConfigDef.CaseInsensitiveValidString.in(NetworkBandwidthMode.SEPARATE.getName(), NetworkBandwidthMode.SHARED.getName()),
                MEDIUM, AutoMQConfig.S3_NETWORK_BANDWIDTH_MODE_DOC)
            .define(AutoMQConfig.S3_NETWORK_REFILL_PERIOD_MS_CONFIG, INT, S3_REFILL_PERIOD_MS, MEDIUM, AutoMQConfig.S3_NETWORK_REFILL_PERIOD_MS_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_LEVEL_CONFIG, STRING, "INFO", MEDIUM, AutoMQConfig.S3_TELEMETRY_METRICS_LEVEL_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_EXPORTER_REPORT_INTERVAL_MS_CONFIG, INT, S3_METRICS_EXPORTER_REPORT_INTERVAL_MS, MEDIUM, AutoMQConfig.S3_TELEMETRY_EXPORTER_REPORT_INTERVAL_MS_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_EXPORTER_URI_CONFIG, PASSWORD, null, HIGH, AutoMQConfig.S3_TELEMETRY_METRICS_EXPORTER_URI_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_TYPE_CONFIG, STRING, AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_TYPE_DEFAULT, ConfigDef.ValidString.in("none", "basic"), MEDIUM, AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_TYPE_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_USERNAME_CONFIG, STRING, null, MEDIUM, AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_USERNAME_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_PASSWORD_CONFIG, PASSWORD, null, MEDIUM, AutoMQConfig.S3_TELEMETRY_METRICS_PROMETHEUS_AUTH_PASSWORD_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_BASE_LABELS_CONFIG, STRING, null, MEDIUM, AutoMQConfig.S3_TELEMETRY_METRICS_BASE_LABELS_DOC)
            .define(AutoMQConfig.S3_BACK_PRESSURE_ENABLED_CONFIG, BOOLEAN, AutoMQConfig.S3_BACK_PRESSURE_ENABLED_DEFAULT, MEDIUM, AutoMQConfig.S3_BACK_PRESSURE_ENABLED_DOC)
            .define(AutoMQConfig.S3_BACK_PRESSURE_COOLDOWN_MS_CONFIG, LONG, AutoMQConfig.S3_BACK_PRESSURE_COOLDOWN_MS_DEFAULT, atLeast(0), MEDIUM, AutoMQConfig.S3_BACK_PRESSURE_COOLDOWN_MS_DOC)
            .define(AutoMQConfig.RETRY_STORM_BACKOFF_ENABLED_CONFIG, BOOLEAN, AutoMQConfig.RETRY_STORM_BACKOFF_ENABLED_DEFAULT, MEDIUM, AutoMQConfig.RETRY_STORM_BACKOFF_ENABLED_DOC)
            .define(AutoMQConfig.RETRY_STORM_BACKOFF_MAX_DELAY_MS_CONFIG, LONG, AutoMQConfig.RETRY_STORM_BACKOFF_MAX_DELAY_MS_DEFAULT, between(0, AutoMQConfig.RETRY_STORM_BACKOFF_MAX_DELAY_MS_MAX), MEDIUM, AutoMQConfig.RETRY_STORM_BACKOFF_MAX_DELAY_MS_DOC)
            .define(AutoMQConfig.KAFKA_GO_METADATA_COMPATIBILITY_ENABLED_CONFIG, BOOLEAN, AutoMQConfig.KAFKA_GO_METADATA_COMPATIBILITY_ENABLED_DEFAULT, MEDIUM, AutoMQConfig.KAFKA_GO_METADATA_COMPATIBILITY_ENABLED_DOC)
            .define(AutoMQConfig.ZONE_ROUTER_CHANNELS_CONFIG, ConfigDef.Type.STRING, null, ConfigDef.Importance.HIGH, AutoMQConfig.ZONE_ROUTER_CHANNELS_DOC)
            .define(AutoMQConfig.ZONE_ROUTER_READER_CACHE_ENABLED_CONFIG, BOOLEAN, false, MEDIUM, AutoMQConfig.ZONE_ROUTER_READER_CACHE_ENABLED_DOC)
            .define(AutoMQConfig.ZONE_ROUTER_REMOTE_IDLE_LINGER_US_CONFIG, INT, AutoMQConfig.ZONE_ROUTER_REMOTE_IDLE_LINGER_US_DEFAULT,
                atLeast(1), MEDIUM, AutoMQConfig.ZONE_ROUTER_REMOTE_IDLE_LINGER_US_DOC)
            .define(AutoMQConfig.ZONE_ROUTER_REMOTE_MAX_LINGER_US_CONFIG, INT, AutoMQConfig.ZONE_ROUTER_REMOTE_MAX_LINGER_US_DEFAULT,
                atLeast(1), MEDIUM, AutoMQConfig.ZONE_ROUTER_REMOTE_MAX_LINGER_US_DOC)
            .define(AutoMQConfig.ZONE_ROUTER_LOCAL_WRITE_MODE_CONFIG, STRING, LocalWriteMode.ROUTER_CHANNEL.configName(),
                ConfigDef.CaseInsensitiveValidString.in(LocalWriteMode.configNames()), MEDIUM, AutoMQConfig.ZONE_ROUTER_LOCAL_WRITE_MODE_DOC)
            // Deprecated config start
            .define(AutoMQConfig.S3_ENDPOINT_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_ENDPOINT_DOC)
            .define(AutoMQConfig.S3_REGION_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_REGION_DOC)
            .define(AutoMQConfig.S3_PATH_STYLE_CONFIG, BOOLEAN, false, LOW, AutoMQConfig.S3_PATH_STYLE_DOC)
            .define(AutoMQConfig.S3_BUCKET_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_BUCKET_DOC)
            .define(AutoMQConfig.S3_OPS_BUCKET_CONFIG, STRING, null, HIGH, AutoMQConfig.S3_OPS_BUCKET_DOC)
            .define(AutoMQConfig.S3_WAL_CAPACITY_CONFIG, LONG, 2147483648L, MEDIUM, AutoMQConfig.S3_WAL_CAPACITY_DOC)
            .define(AutoMQConfig.S3_WAL_THREAD_CONFIG, INT, 8, MEDIUM, AutoMQConfig.S3_WAL_THREAD_DOC)
            .define(AutoMQConfig.S3_WAL_IOPS_CONFIG, INT, 3000, MEDIUM, AutoMQConfig.S3_WAL_IOPS_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_OPS_ENABLED_CONFIG, BOOLEAN, true, HIGH, AutoMQConfig.S3_TELEMETRY_OPS_ENABLED_DOC)
            .define(AutoMQConfig.S3_METRICS_ENABLE_CONFIG, BOOLEAN, true, MEDIUM, AutoMQConfig.S3_METRICS_ENABLE_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_METRICS_EXPORTER_TYPE_CONFIG, STRING, null, MEDIUM, AutoMQConfig.S3_TELEMETRY_METRICS_EXPORTER_TYPE_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_EXPORTER_OTLP_ENDPOINT_CONFIG, STRING, null, MEDIUM, AutoMQConfig.S3_TELEMETRY_EXPORTER_OTLP_ENDPOINT_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_EXPORTER_OTLP_PROTOCOL_CONFIG, STRING, S3_EXPORTER_OTLPPROTOCOL, MEDIUM, AutoMQConfig.S3_TELEMETRY_EXPORTER_OTLP_PROTOCOL_DOC)
            .define(AutoMQConfig.S3_TELEMETRY_EXPORTER_OTLP_COMPRESSION_ENABLE_CONFIG, BOOLEAN, false, MEDIUM, AutoMQConfig.S3_TELEMETRY_EXPORTER_OTLP_COMPRESSION_ENABLE_DOC)
            .define(AutoMQConfig.S3_METRICS_EXPORTER_PROM_HOST_CONFIG, STRING, "localhost", MEDIUM, AutoMQConfig.S3_METRICS_EXPORTER_PROM_HOST_DOC)
            .define(AutoMQConfig.S3_METRICS_EXPORTER_PROM_PORT_CONFIG, INT, 9090, MEDIUM, AutoMQConfig.S3_METRICS_EXPORTER_PROM_PORT_DOC)
            .define(AutoMQConfig.TABLE_TOPIC_SCHEMA_REGISTRY_URL_CONFIG, STRING, null, MEDIUM, AutoMQConfig.TABLE_TOPIC_SCHEMA_REGISTRY_URL_DOC)
            .define(TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_CONFIG, INT, TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_DEFAULT,
                atLeast(1), MEDIUM, TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_DOC);
    }

    private final long nodeEpoch = System.currentTimeMillis();
    private List<BucketURI> dataBuckets;
    private List<BucketURI> opsBuckets;
    private String walConfig;
    private String metricsExporterURI;
    private List<Pair<String, String>> baseLabels;
    @SuppressWarnings("OptionalUsedAsFieldOrParameterType")
    private Optional<List<BucketURI>> zoneRouterChannels;
    private LocalWriteMode zoneRouterLocalWriteMode;
    private boolean zoneRouterReaderCacheEnabled;

    public AutoMQConfig setup(KafkaConfig config) {
        dataBuckets = genDataBuckets(config);
        opsBuckets = genOpsBuckets(config);
        walConfig = genWALConfig(config);
        metricsExporterURI = genMetricsExporterURI(config);
        baseLabels = parseBaseLabels(config);
        zoneRouterChannels = genZoneRouterChannels(config);
        zoneRouterReaderCacheEnabled = config.getBoolean(ZONE_ROUTER_READER_CACHE_ENABLED_CONFIG);
        zoneRouterLocalWriteMode = LocalWriteMode.fromName(config.getString(ZONE_ROUTER_LOCAL_WRITE_MODE_CONFIG));
        return this;
    }

    public long nodeEpoch() {
        return nodeEpoch;
    }

    public List<BucketURI> dataBuckets() {
        return dataBuckets;
    }

    public List<BucketURI> opsBuckets() {
        return opsBuckets;
    }

    public String metricsExporterURI() {
        return metricsExporterURI;
    }

    public String walConfig() {
        return walConfig;
    }

    public List<Pair<String, String>> baseLabels() {
        return baseLabels;
    }

    public Optional<List<BucketURI>> zoneRouterChannels() {
        return zoneRouterChannels;
    }

    /**
     * Returns the configured persistence path for ZeroZone writes targeting a local Partition.
     */
    public LocalWriteMode zoneRouterLocalWriteMode() {
        return zoneRouterLocalWriteMode;
    }

    /**
     * Returns whether RouterWAL readers share a whole-object cache, fixed at broker startup.
     */
    public boolean zoneRouterReaderCacheEnabled() {
        return zoneRouterReaderCacheEnabled;
    }

    private static List<BucketURI> genDataBuckets(KafkaConfig config) {
        String dataBuckets = config.getString(S3_DATA_BUCKETS_CONFIG);
        String oldEndpoint = config.getString(S3_ENDPOINT_CONFIG);
        String oldRegion = config.getString(S3_REGION_CONFIG);
        String oldBucket = config.getString(S3_BUCKET_CONFIG);
        boolean oldPathStyle = config.getBoolean(S3_PATH_STYLE_CONFIG);
        boolean oldConfigNotExist = StringUtils.isAllBlank(oldEndpoint, oldRegion, oldBucket);
        if (!oldConfigNotExist && StringUtils.isNotBlank(dataBuckets)) {
            LOGGER.warn("The s3.endpoint, s3.region, s3.bucket and s3.path.style configs are deprecated. The new s3.data.buckets config should be used.");
        }
        if (StringUtils.isBlank(dataBuckets)) {
            dataBuckets = "0@s3://" + oldBucket + "?region=" + oldRegion + "&endpoint=" + oldEndpoint + "&pathStyle=" + oldPathStyle;
        }
        return BucketURI.parseBuckets(dataBuckets);
    }

    private static List<BucketURI> genOpsBuckets(KafkaConfig config) {
        String opsBuckets = config.getString(S3_OPS_BUCKETS_CONFIG);
        String oldOpsBucket = config.getString(S3_OPS_BUCKET_CONFIG);
        if (StringUtils.isNotBlank(oldOpsBucket)) {
            LOGGER.warn("The s3.ops.bucket config is deprecated. The new s3.ops.buckets config should be used.");
        }
        return BucketURI.parseBuckets(opsBuckets);
    }

    private static String genWALConfig(KafkaConfig config) {
        String walConfig = config.getString(S3_WAL_PATH_CONFIG);
        if (walConfig == null) {
            return null;
        }
        if (walConfig.contains("@")) {
            return walConfig;
        }
        walConfig = String.format("0@file://%s?capacity=%d&iops=%d&iodepth=%d",
            walConfig,
            config.getLong(S3_WAL_CAPACITY_CONFIG),
            config.getInt(S3_WAL_IOPS_CONFIG),
            config.getInt(S3_WAL_THREAD_CONFIG));
        return walConfig;
    }

    private static String genMetricsExporterURI(KafkaConfig config) {
        Password pwd = config.getPassword(S3_TELEMETRY_METRICS_EXPORTER_URI_CONFIG);
        String uri = pwd == null ? null : pwd.value();
        if (uri == null) {
            uri = buildMetrixExporterURIWithOldConfigs(config);
        }
        if (!uri.contains(TELEMETRY_EXPORTER_TYPE_OPS)) {
            uri += "," + buildOpsExporterURI();
        }
        return uri;
    }

    private static String buildMetrixExporterURIWithOldConfigs(KafkaConfig kafkaConfig) {
        if (!kafkaConfig.getBoolean(S3_METRICS_ENABLE_CONFIG)) {
            return "";
        }
        List<String> exportedUris = new ArrayList<>();
        String exporterTypes = kafkaConfig.getString(S3_TELEMETRY_METRICS_EXPORTER_TYPE_CONFIG);
        if (!StringUtils.isBlank(exporterTypes)) {
            String[] exporterTypeArray = exporterTypes.split(",");
            for (String exporterType : exporterTypeArray) {
                exporterType = exporterType.trim();
                switch (exporterType) {
                    case TELEMETRY_EXPORTER_TYPE_OTLP:
                        exportedUris.add(buildOTLPExporterURI(kafkaConfig));
                        break;
                    case TELEMETRY_EXPORTER_TYPE_PROMETHEUS:
                        exportedUris.add(buildPrometheusExporterURI(kafkaConfig));
                        break;
                    default:
                        LOGGER.error("illegal metrics exporter type: {}", exporterType);
                        break;
                }
            }
        }

        if (kafkaConfig.getBoolean(S3_TELEMETRY_OPS_ENABLED_CONFIG)) {
            exportedUris.add(buildOpsExporterURI());
        }

        return String.join(",", exportedUris);
    }

    private static String buildOTLPExporterURI(KafkaConfig kafkaConfig) {
        String endpoint = kafkaConfig.getString(S3_TELEMETRY_EXPORTER_OTLP_ENDPOINT_CONFIG);
        if (StringUtils.isBlank(endpoint)) {
            return "";
        }
        StringBuilder uriBuilder = new StringBuilder()
            .append(TELEMETRY_EXPORTER_TYPE_OTLP)
            .append("://?endpoint=").append(endpoint);
        String protocol = kafkaConfig.getString(S3_TELEMETRY_EXPORTER_OTLP_PROTOCOL_CONFIG);
        if (StringUtils.isNotBlank(protocol)) {
            uriBuilder.append("&protocol=").append(protocol);
        }
        if (kafkaConfig.getBoolean(S3_TELEMETRY_EXPORTER_OTLP_COMPRESSION_ENABLE_CONFIG)) {
            uriBuilder.append("&compression=gzip");
        }
        return uriBuilder.toString();
    }

    private static String buildPrometheusExporterURI(KafkaConfig kafkaConfig) {
        return TELEMETRY_EXPORTER_TYPE_PROMETHEUS + URI_DELIMITER +
            "host" + "=" + kafkaConfig.getString(S3_METRICS_EXPORTER_PROM_HOST_CONFIG) + "&" +
            "port" + "=" + kafkaConfig.getInt(S3_METRICS_EXPORTER_PROM_PORT_CONFIG);
    }

    private static String buildOpsExporterURI() {
        return TELEMETRY_EXPORTER_TYPE_OPS + URI_DELIMITER;
    }

    private static List<Pair<String, String>> parseBaseLabels(KafkaConfig config) {
        String baseLabels = config.getString(S3_TELEMETRY_METRICS_BASE_LABELS_CONFIG);
        if (Utils.isBlank(baseLabels)) {
            return Collections.emptyList();
        }
        List<Pair<String, String>> labels = new ArrayList<>();
        for (String label : baseLabels.split(",")) {
            String[] kv = label.split("=");
            if (kv.length != 2) {
                LOGGER.error("Invalid base label: {}", label);
                continue;
            }
            labels.add(Pair.of(kv[0], kv[1]));
        }
        return labels;
    }


    private static Optional<List<BucketURI>> genZoneRouterChannels(KafkaConfig config) {
        String str = config.getString(ZONE_ROUTER_CHANNELS_CONFIG);
        if (StringUtils.isBlank(str)) {
            return Optional.empty();
        }
        List<BucketURI> buckets = BucketURI.parseBuckets(str);
        if (buckets.isEmpty()) {
            return Optional.empty();
        } else {
            return Optional.of(buckets);
        }
    }
}
