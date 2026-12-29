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

package kafka.log.stream.s3;

import kafka.log.stream.s3.metadata.StreamMetadataManager;
import kafka.log.stream.s3.network.ControllerRequestSender;
import kafka.log.stream.s3.node.NodeManager;
import kafka.log.stream.s3.node.NodeManagerStub;
import kafka.log.stream.s3.node.NoopNodeManager;
import kafka.log.stream.s3.objects.ControllerObjectManager;
import kafka.log.stream.s3.streams.ControllerStreamManager;
import kafka.log.stream.s3.wal.ConfirmWal;
import kafka.log.stream.s3.wal.DefaultWalFactory;
import kafka.server.BrokerServer;

import org.apache.kafka.image.MetadataImage;
import org.apache.kafka.server.common.automq.AutoMQVersion;

import com.automq.stream.Context;
import com.automq.stream.api.Client;
import com.automq.stream.api.KVClient;
import com.automq.stream.api.StreamClient;
import com.automq.stream.s3.Config;
import com.automq.stream.s3.S3Storage;
import com.automq.stream.s3.S3StreamClient;
import com.automq.stream.s3.cache.AsyncStreamRecordBatchDiskCache;
import com.automq.stream.s3.cache.S3BlockCache;
import com.automq.stream.s3.cache.blockcache.DefaultObjectReaderFactory;
import com.automq.stream.s3.cache.blockcache.ObjectReaderFactory;
import com.automq.stream.s3.cache.blockcache.StreamReaders;
import com.automq.stream.s3.compact.CompactionManager;
import com.automq.stream.s3.failover.Failover;
import com.automq.stream.s3.failover.FailoverFactory;
import com.automq.stream.s3.failover.FailoverRequest;
import com.automq.stream.s3.failover.FailoverResponse;
import com.automq.stream.s3.failover.ForceCloseStorageFailureHandler;
import com.automq.stream.s3.failover.HaltStorageFailureHandler;
import com.automq.stream.s3.failover.StorageFailureHandlerChain;
import com.automq.stream.s3.index.LocalStreamRangeIndexCache;
import com.automq.stream.s3.network.GlobalNetworkBandwidthLimiters;
import com.automq.stream.s3.network.NetworkBandwidthLimiter;
import com.automq.stream.s3.objects.ObjectManager;
import com.automq.stream.s3.operator.ObjectStorage;
import com.automq.stream.s3.operator.ObjectStorageFactory;
import com.automq.stream.s3.operator.ReadExecutionContext;
import com.automq.stream.s3.streams.StreamManager;
import com.automq.stream.s3.wal.DefaultWalHandle;
import com.automq.stream.s3.wal.WalFactory;
import com.automq.stream.s3.wal.WalHandle;
import com.automq.stream.s3.wal.WriteAheadLog;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.concurrent.CompletableFuture;

import static com.automq.stream.s3.operator.ObjectStorageFactory.EXTENSION_TYPE_BACKGROUND;
import static com.automq.stream.s3.operator.ObjectStorageFactory.EXTENSION_TYPE_KEY;
import static com.automq.stream.s3.operator.ObjectStorageFactory.EXTENSION_TYPE_MAIN;

public class DefaultS3Client implements Client {
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultS3Client.class);
    protected final Config config;
    private StreamMetadataManager metadataManager;

    protected ControllerRequestSender requestSender;

    protected ObjectStorage mainObjectStorage;
    protected ObjectStorage backgroundObjectStorage;

    protected WriteAheadLog writeAheadLog;
    protected StorageFailureHandlerChain storageFailureHandlerChain;
    protected S3Storage storage;
    private AsyncStreamRecordBatchDiskCache snapshotDiskCache;

    protected ObjectReaderFactory objectReaderFactory;
    protected S3BlockCache blockCache;

    protected ObjectManager objectManager;

    protected StreamManager streamManager;

    protected NodeManager nodeManager;

    protected CompactionManager compactionManager;

    protected S3StreamClient streamClient;

    protected KVClient kvClient;

    protected Failover failover;

    protected NetworkBandwidthLimiter networkInboundLimiter;
    protected NetworkBandwidthLimiter networkOutboundLimiter;

    protected BrokerServer brokerServer;
    protected LocalStreamRangeIndexCache localIndexCache;

    public DefaultS3Client(BrokerServer brokerServer, Config config) {
        this.brokerServer = brokerServer;
        this.config = config;
    }

    @Override
    public void start() {
        setupNetworkLimiters();

        this.localIndexCache = LocalStreamRangeIndexCache.create();
        this.objectReaderFactory = new DefaultObjectReaderFactory(() -> this.mainObjectStorage);
        this.metadataManager = new StreamMetadataManager(brokerServer, config.nodeId(), objectReaderFactory, localIndexCache);
        this.requestSender = new ControllerRequestSender(brokerServer, new ControllerRequestSender.RetryPolicyContext(config.controllerRequestRetryMaxCount(),
            config.controllerRequestRetryBaseDelayMs()));
        this.streamManager = newStreamManager(config.nodeId(), config.nodeEpoch(), false);
        this.objectManager = newObjectManager(config.nodeId(), config.nodeEpoch(), false);
        this.mainObjectStorage = newMainObjectStorage();
        if (!mainObjectStorage.readinessCheck()) {
            throw new IllegalArgumentException(String.format("%s is not ready", config.dataBuckets()));
        }
        this.backgroundObjectStorage = newBackgroundObjectStorage();
        localIndexCache.init(config.nodeId(), backgroundObjectStorage);
        localIndexCache.start();
        this.objectManager.setCommitStreamSetObjectHook(localIndexCache::updateIndexFromRequest);
        this.blockCache = new StreamReaders(this.config.blockCacheSize(), objectManager, mainObjectStorage, objectReaderFactory);
        this.compactionManager = new CompactionManager(this.config, this.objectManager, this.streamManager, backgroundObjectStorage);
        this.writeAheadLog = buildWAL();
        this.storageFailureHandlerChain = new StorageFailureHandlerChain();
        this.storage = newS3Storage();
        try {
            this.storage.setLocalStreamRangeIndexCache(localIndexCache);
            // stream object compactions share the same object storage with stream set object compactions
            this.streamClient = new S3StreamClient(this.streamManager, this.storage, this.objectManager, backgroundObjectStorage, this.config, networkInboundLimiter, networkOutboundLimiter);
            storageFailureHandlerChain.addHandler(new ForceCloseStorageFailureHandler(streamClient));
            storageFailureHandlerChain.addHandler(new HaltStorageFailureHandler());
            this.kvClient = new ControllerKVClient(this.requestSender);
            Context.instance().kvClient(this.kvClient);
            this.failover = failover();
            this.storage.startup();
            this.compactionManager.start();
        } catch (RuntimeException | Error e) {
            closeSnapshotDiskCache();
            throw e;
        }
        LOGGER.info("S3Client started");
    }

    @Override
    public void shutdown() {
        try {
            this.compactionManager.shutdown();
            this.streamClient.shutdown();
            this.storage.shutdown();
        } finally {
            closeSnapshotDiskCache();
        }
        // Network limiters are process-level singletons managed by GlobalNetworkBandwidthLimiters.
        this.requestSender.shutdown();
        LOGGER.info("S3Client shutdown successfully");
    }

    protected void setupNetworkLimiters() {
        GlobalNetworkBandwidthLimiters.instance().setup(
            config.networkBandwidthMode(), config.networkBaselineBandwidth(), config.refillPeriodMs());
        networkInboundLimiter = GlobalNetworkBandwidthLimiters.instance().inbound();
        networkOutboundLimiter = GlobalNetworkBandwidthLimiters.instance().outbound();
    }

    @Override
    public StreamClient streamClient() {
        return this.streamClient;
    }

    @Override
    public KVClient kvClient() {
        return this.kvClient;
    }

    @Override
    public CompletableFuture<FailoverResponse> failover(FailoverRequest request) {
        return this.failover.failover(request);
    }

    protected WriteAheadLog buildWAL() {
        String clusterId = brokerServer.clusterId();
        WalHandle walHandle = new DefaultWalHandle(clusterId);
        WalFactory factory = new DefaultWalFactory(config.nodeId(), config.objectTagging(), networkInboundLimiter, networkOutboundLimiter);
        return new ConfirmWal(config.nodeId(), config.nodeEpoch(), config.walConfig(), false, factory, getNodeManager(), walHandle);
    }

    protected ObjectStorage newMainObjectStorage() {
        return ObjectStorageFactory.instance().builder()
            .buckets(config.dataBuckets())
            .tagging(config.objectTagging())
            .extension(EXTENSION_TYPE_KEY, EXTENSION_TYPE_MAIN)
            .readExecutionContext(ReadExecutionContext.BLOCK_CACHE)
            .readWriteIsolate(true)
            .inboundLimiter(networkInboundLimiter)
            .outboundLimiter(networkOutboundLimiter)
            .threadPrefix("main")
            .build();
    }

    protected ObjectStorage newBackgroundObjectStorage() {
        return ObjectStorageFactory.instance().builder()
            .buckets(config.dataBuckets())
            .tagging(config.objectTagging())
            .extension(EXTENSION_TYPE_KEY, EXTENSION_TYPE_BACKGROUND)
            .readExecutionContext(ReadExecutionContext.BACKGROUND)
            .readWriteIsolate(false)
            .inboundLimiter(networkInboundLimiter)
            .outboundLimiter(networkOutboundLimiter)
            .threadPrefix("background")
            .build();
    }

    protected StreamManager newStreamManager(int nodeId, long nodeEpoch, boolean failoverMode) {
        return new ControllerStreamManager(this.metadataManager, this.requestSender, nodeId, nodeEpoch,
            this::getAutoMQVersion, failoverMode);
    }

    protected ObjectManager newObjectManager(int nodeId, long nodeEpoch, boolean failoverMode) {
        return new ControllerObjectManager(this.requestSender, this.metadataManager, nodeId, nodeEpoch,
            this::getAutoMQVersion, failoverMode);
    }

    protected S3Storage newS3Storage() {
        snapshotDiskCache = newSnapshotDiskCache();
        try {
            return new S3Storage(config, writeAheadLog, streamManager, objectManager, blockCache,
                mainObjectStorage, storageFailureHandlerChain, snapshotDiskCache);
        } catch (RuntimeException | Error e) {
            closeSnapshotDiskCache();
            throw e;
        }
    }

    /** Creates the best-effort disk backend only for enabled snapshot caches with positive capacity. */
    protected AsyncStreamRecordBatchDiskCache newSnapshotDiskCache() {
        if (!config.snapshotReadEnable() || config.snapshotReadCacheDiskSize() == 0) {
            return null;
        }
        String path = config.snapshotReadCacheDiskPath();
        if (path == null || path.isBlank()) {
            LOGGER.warn("Snapshot disk cache disabled: a dedicated backing-file path is required");
            return null;
        }
        try {
            Path parent = Path.of(path).toAbsolutePath().getParent();
            if (parent == null || !Files.isDirectory(parent)
                || Files.getFileStore(parent).getUsableSpace() < config.snapshotReadCacheDiskSize()) {
                throw new IOException("Snapshot disk cache needs an existing directory with sufficient free space");
            }
            return new AsyncStreamRecordBatchDiskCache(path, config.snapshotReadCacheDiskSize(),
                config.snapshotReadCacheDiskMaxEntries(), config.snapshotReadCacheDiskThreads(),
                config.snapshotReadCacheDiskQueueCapacity(), config.snapshotReadCacheDiskMaxPendingBytes());
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("Snapshot disk cache initialization failed; using RAM and block cache", e);
            return null;
        }
    }

    private void closeSnapshotDiskCache() {
        if (snapshotDiskCache != null) {
            snapshotDiskCache.close();
            snapshotDiskCache = null;
        }
    }

    protected Failover failover() {
        return new Failover(new FailoverFactory() {
            @Override
            public StreamManager getStreamManager(int nodeId, long nodeEpoch) {
                return newStreamManager(nodeId, nodeEpoch, true);
            }

            @Override
            public ObjectManager getObjectManager(int nodeId, long nodeEpoch) {
                return newObjectManager(nodeId, nodeEpoch, true);
            }

            @Override
            public WriteAheadLog getWal(FailoverRequest request) {
                String clusterId = brokerServer.clusterId();
                int nodeId = request.getNodeId();
                long nodeEpoch = request.getNodeEpoch();
                WalHandle walHandle = new DefaultWalHandle(clusterId);
                WalFactory factory = new DefaultWalFactory(nodeId, config.objectTagging(), networkInboundLimiter, networkOutboundLimiter);
                NodeManager nodeManager = new NodeManagerStub(requestSender, nodeId, nodeEpoch, Collections.emptyMap());
                return new ConfirmWal(nodeId, nodeEpoch, request.getKraftWalConfigs(), true, factory, nodeManager, walHandle);
            }
        }, (wal, sm, om, logger) -> {
            try {
                storage.recover(wal, sm, om, logger);
            } catch (Throwable e) {
                throw new RuntimeException(e);
            }
        });
    }

    protected AutoMQVersion getAutoMQVersion() {
        if (brokerServer.metadataCache().currentImage() == MetadataImage.EMPTY) {
            throw new IllegalStateException("The image should be loaded first");
        }
        return brokerServer.metadataCache().autoMQVersion();
    }

    private NodeManager getNodeManager() {
        if (this.nodeManager == null) {
            this.nodeManager = config.version().isWalRegistrationSupported()
                ? new NodeManagerStub(this.requestSender, config.nodeId(), config.nodeEpoch(), new HashMap<>())
                : new NoopNodeManager(config.nodeId(), config.nodeEpoch());
        }
        return this.nodeManager;
    }
}
