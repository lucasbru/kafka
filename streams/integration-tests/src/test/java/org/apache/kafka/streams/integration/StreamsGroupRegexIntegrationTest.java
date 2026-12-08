/*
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
package org.apache.kafka.streams.integration;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.coordinator.group.GroupCoordinatorConfig;
import org.apache.kafka.streams.GroupProtocol;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.integration.utils.EmbeddedKafkaCluster;
import org.apache.kafka.streams.integration.utils.IntegrationTestUtils;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.test.TestUtils;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.IOException;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.regex.Pattern;

import static org.apache.kafka.common.utils.Utils.mkEntry;
import static org.apache.kafka.common.utils.Utils.mkMap;
import static org.apache.kafka.common.utils.Utils.mkObjectProperties;
import static org.apache.kafka.common.utils.Utils.mkProperties;
import static org.apache.kafka.streams.integration.utils.IntegrationTestUtils.startApplicationAndWaitUntilRunning;

/**
 * A Streams application that subscribes to topics by regular expression and uses the Streams group protocol: the group
 * coordinator resolves the regular expression, and the application processes the records of topics that exist when
 * it starts as well as the records of topics that are created later.
 */
@Timeout(300)
@Tag("integration")
public class StreamsGroupRegexIntegrationTest {
    private static final Properties BROKER_CONFIG = mkProperties(mkMap(
        mkEntry(GroupCoordinatorConfig.STREAMS_GROUP_REGEX_REFRESH_INTERVAL_MS_CONFIG, "10000")
    ));

    public static final EmbeddedKafkaCluster CLUSTER = new EmbeddedKafkaCluster(1, BROKER_CONFIG);

    @BeforeAll
    public static void startCluster() throws IOException {
        CLUSTER.start();
    }

    @AfterAll
    public static void closeCluster() {
        CLUSTER.stop();
    }

    @Test
    public void shouldProcessTopicsMatchedWhenStartingAndTopicsCreatedLater() throws Exception {
        final String prefix = "regex-in-";
        final String outputTopic = "regex-out";
        CLUSTER.createTopic(prefix + "1");
        CLUSTER.createTopic(outputTopic);

        final StreamsBuilder builder = new StreamsBuilder();
        builder.<String, String>stream(Pattern.compile(prefix + "\\d"))
            .to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));

        try (final KafkaStreams streams = new KafkaStreams(builder.build(), streamsProperties("regex-app"))) {
            startApplicationAndWaitUntilRunning(streams);

            produce(prefix + "1", new KeyValue<>("a", "1"));
            IntegrationTestUtils.waitUntilFinalKeyValueRecordsReceived(consumerProperties(), outputTopic, List.of(new KeyValue<>("a", "1")));

            // a topic that matches the regular expression is created after the application started, and one that
            // does not match is ignored
            CLUSTER.createTopic(prefix + "2");
            CLUSTER.createTopic("other-topic");
            produce("other-topic", new KeyValue<>("ignored", "x"));
            produce(prefix + "2", new KeyValue<>("b", "2"));
            IntegrationTestUtils.waitUntilFinalKeyValueRecordsReceived(
                consumerProperties(), outputTopic, List.of(new KeyValue<>("a", "1"), new KeyValue<>("b", "2")));
        }
    }

    private static void produce(final String topic, final KeyValue<String, String> record) {
        IntegrationTestUtils.produceKeyValuesSynchronously(
            topic,
            List.of(record),
            TestUtils.producerConfig(CLUSTER.bootstrapServers(), StringSerializer.class, StringSerializer.class),
            CLUSTER.time
        );
    }

    private static Properties consumerProperties() {
        return TestUtils.consumerConfig(CLUSTER.bootstrapServers(), StringDeserializer.class, StringDeserializer.class);
    }

    private static Properties streamsProperties(final String appId) {
        return mkObjectProperties(
            mkMap(
                mkEntry(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, CLUSTER.bootstrapServers()),
                mkEntry(StreamsConfig.APPLICATION_ID_CONFIG, appId),
                mkEntry(StreamsConfig.STATE_DIR_CONFIG, TestUtils.tempDirectory().getPath()),
                mkEntry(StreamsConfig.GROUP_PROTOCOL_CONFIG, GroupProtocol.STREAMS.name().toLowerCase(Locale.getDefault())),
                mkEntry(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 100L),
                mkEntry(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1),
                mkEntry(StreamsConfig.consumerPrefix(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG), "earliest"),
                mkEntry(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName()),
                mkEntry(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class.getName())
            )
        );
    }
}
