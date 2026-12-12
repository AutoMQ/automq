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

import kafka.automq.AutoMQConfig;
import kafka.automq.table.events.AvroCodec;
import kafka.automq.table.events.Envelope;
import kafka.automq.table.events.Event;
import kafka.automq.utils.ClientUtils;
import kafka.server.KafkaConfig;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;

public class Channel {
    public static final long LATEST_OFFSET = -1L;
    private static final Logger LOGGER = LoggerFactory.getLogger(Channel.class);
    private static final String CONTROL_TOPIC = "__automq_table_control";
    private static final String DATA_TOPIC = "__automq_table_data";
    private static final long DEFAULT_PRODUCER_BUFFER_MEMORY = 32 * 1024 * 1024L;
    private static final int MAX_PARTITION_FETCH_BYTES = 20 * 1024 * 1024;
    private final Properties clientBaseConfigs;
    private final int receiveBufferBytes;
    private final Duration pollTimeout;
    private final KafkaProducer<byte[], byte[]> producer;
    private volatile int dataTopicPartitionNums = -1;

    public Channel(KafkaConfig kafkaConfig) {
        clientBaseConfigs = ClientUtils.clusterClientBaseConfig(kafkaConfig);
        receiveBufferBytes = kafkaConfig.getInt(AutoMQConfig.TABLE_TOPIC_CONSUMER_RECEIVE_BUFFER_BYTES_CONFIG);
        pollTimeout = Duration.ofMillis(kafkaConfig.getInt(AutoMQConfig.TABLE_TOPIC_CONSUMER_POLL_TIMEOUT_MS_CONFIG));
        Properties props = new Properties();
        props.putAll(clientBaseConfigs);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        int maxRequestSize = kafkaConfig.getInt(AutoMQConfig.TABLE_TOPIC_PRODUCER_MAX_REQUEST_SIZE_CONFIG);
        props.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, maxRequestSize);
        props.putIfAbsent(ProducerConfig.BUFFER_MEMORY_CONFIG, Math.max(DEFAULT_PRODUCER_BUFFER_MEMORY, maxRequestSize));
        producer = new KafkaProducer<>(props);
    }

    public void send(String topic, Event event) throws Exception {
        asyncSend(topic, event).get();
    }

    public CompletableFuture<Void> asyncSend(String topic, Event event) {
        CompletableFuture<Void> cf = new CompletableFuture<>();
        try {
            Callback callback = new Callback() {
                @Override
                public void onCompletion(RecordMetadata metadata, Exception e) {
                    if (e != null) {
                        cf.completeExceptionally(e);
                    } else {
                        cf.complete(null);
                    }
                }
            };
            switch (event.type()) {
                case COMMIT_REQUEST:
                    producer.send(new ProducerRecord<>(CONTROL_TOPIC, 0, null, AvroCodec.encode(event)), callback);
                    break;
                case COMMIT_RESPONSE:
                    int partitionId = Math.abs(topic.hashCode() % dataTopicPartitionNums());
                    producer.send(new ProducerRecord<>(DATA_TOPIC, partitionId, null, AvroCodec.encode(event)), callback);
                    break;
                default:
                    throw new IllegalArgumentException("Unknown event type: " + event.type());
            }
        } catch (Throwable e) {
            cf.completeExceptionally(e);
        }
        return cf;
    }

    private Properties consumerProperties(String groupId) {
        Properties props = new Properties();
        props.putAll(clientBaseConfigs);
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.RECEIVE_BUFFER_CONFIG, receiveBufferBytes);
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, MAX_PARTITION_FETCH_BYTES);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return props;
    }

    public SubChannel subscribeControl() {
        @SuppressWarnings("resource")
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProperties("automq-table-control-consumer"));
        consumer.assign(List.of(new TopicPartition(CONTROL_TOPIC, 0)));
        return new KafkaConsumerSubChannel(consumer, pollTimeout);
    }

    public SubChannel subscribeData(String topic, long offset) {
        @SuppressWarnings("resource")
        KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(consumerProperties("automq-table-data-consumer"));
        int partitionNums = dataTopicPartitionNums();
        TopicPartition topicPartition = new TopicPartition(DATA_TOPIC, Math.abs(topic.hashCode() % partitionNums));
        consumer.assign(List.of(topicPartition));
        if (offset == LATEST_OFFSET) {
            consumer.seekToEnd(List.of(topicPartition));
        } else {
            consumer.seek(topicPartition, offset);
        }
        return new KafkaConsumerSubChannel(consumer, pollTimeout);
    }

    private int dataTopicPartitionNums() {
        if (dataTopicPartitionNums > 0) {
            return dataTopicPartitionNums;
        }
        synchronized (this) {
            if (dataTopicPartitionNums > 0) {
                return dataTopicPartitionNums;
            }
            dataTopicPartitionNums = producer.partitionsFor(DATA_TOPIC).size();
            return dataTopicPartitionNums;
        }
    }

    public interface SubChannel {
        Envelope poll();

        void close();
    }

    public static class KafkaConsumerSubChannel implements SubChannel {
        private final KafkaConsumer<byte[], byte[]> consumer;
        private final Duration pollTimeout;
        private final Queue<Envelope> left = new LinkedBlockingQueue<>();

        /** Wraps the assigned consumer and uses the timeout only when no decoded envelopes remain. */
        public KafkaConsumerSubChannel(KafkaConsumer<byte[], byte[]> consumer, Duration pollTimeout) {
            this.consumer = consumer;
            this.pollTimeout = pollTimeout;
        }

        @Override
        public Envelope poll() {
            if (!left.isEmpty()) {
                return left.poll();
            }
            ConsumerRecords<byte[], byte[]> records = consumer.poll(pollTimeout);
            records.forEach(record -> {
                try {
                    Event event = AvroCodec.decode(record.value());
                    left.add(new Envelope(record.partition(), record.offset(), event));
                } catch (IOException e) {
                    LOGGER.error("decode fail");
                }
            });
            return left.poll();
        }

        @Override
        public void close() {
            consumer.close();
        }
    }

}
