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
package org.apache.kafka.tools.consumer;

import org.apache.kafka.common.protocol.MessageUtil;
import org.apache.kafka.coordinator.group.generated.ConsumerGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupMetadataValue;
import org.apache.kafka.coordinator.group.generated.StreamsGroupResolvedRegexKey;
import org.apache.kafka.coordinator.group.generated.StreamsGroupResolvedRegexValue;

import org.junit.jupiter.params.provider.Arguments;

import java.util.List;
import java.util.stream.Stream;

public class StreamsGroupMessageFormatterTest extends CoordinatorRecordMessageFormatterTest {
    private static final StreamsGroupMetadataKey STREAMS_GROUP_METADATA_KEY = new StreamsGroupMetadataKey()
        .setGroupId("group-id");
    private static final StreamsGroupMetadataValue STREAMS_GROUP_METADATA_VALUE = new StreamsGroupMetadataValue()
        .setEpoch(1)
        .setMetadataHash(2)
        .setValidatedTopologyEpoch(3);
    private static final StreamsGroupResolvedRegexKey STREAMS_GROUP_RESOLVED_REGEX_KEY = new StreamsGroupResolvedRegexKey()
        .setGroupId("group-id")
        .setRegularExpression("topic.*");
    private static final StreamsGroupResolvedRegexValue STREAMS_GROUP_RESOLVED_REGEX_VALUE = new StreamsGroupResolvedRegexValue()
        .setTopics(List.of("topic-1", "topic-2"))
        .setVersion(1)
        .setTimestamp(1234);
    private static final ConsumerGroupMetadataKey CONSUMER_GROUP_METADATA_KEY = new ConsumerGroupMetadataKey()
        .setGroupId("group-id");

    @Override
    protected CoordinatorRecordMessageFormatter formatter() {
        return new StreamsGroupMessageFormatter();
    }

    @Override
    protected Stream<Arguments> parameters() {
        return Stream.of(
            Arguments.of(
                MessageUtil.toVersionPrefixedByteBuffer((short) 25, STREAMS_GROUP_RESOLVED_REGEX_KEY).array(),
                MessageUtil.toVersionPrefixedByteBuffer((short) 0, STREAMS_GROUP_RESOLVED_REGEX_VALUE).array(),
                """
                    {"key":{"type":25,"data":{"groupId":"group-id","regularExpression":"topic.*"}},
                     "value":{"version":0,
                              "data":{"topics":["topic-1","topic-2"],
                                      "version":1,
                                      "timestamp":1234}}}
                """
            ),
            Arguments.of(
                MessageUtil.toVersionPrefixedByteBuffer((short) 25, STREAMS_GROUP_RESOLVED_REGEX_KEY).array(),
                null,
                """
                    {"key":{"type":25,"data":{"groupId":"group-id","regularExpression":"topic.*"}},"value":null}
                """
            ),
            Arguments.of(
                MessageUtil.toVersionPrefixedByteBuffer((short) 17, STREAMS_GROUP_METADATA_KEY).array(),
                MessageUtil.toVersionPrefixedByteBuffer((short) 0, STREAMS_GROUP_METADATA_VALUE).array(),
                """
                    {"key":{"type":17,"data":{"groupId":"group-id"}},
                     "value":{"version":0,
                              "data":{"epoch":1,
                                      "metadataHash":2,
                                      "validatedTopologyEpoch":3}}}
                """
            ),
            Arguments.of(
                MessageUtil.toVersionPrefixedByteBuffer((short) 3, CONSUMER_GROUP_METADATA_KEY).array(),
                null,
                ""
            ),
            Arguments.of(null, null, "")
        );
    }
}
