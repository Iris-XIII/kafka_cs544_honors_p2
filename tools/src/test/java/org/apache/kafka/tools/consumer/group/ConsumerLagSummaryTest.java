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

package org.apache.kafka.tools.consumer.group;

import org.apache.kafka.common.TopicPartition;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ConsumerLagSummaryTest {

    private PartitionAssignmentState assignment(
        int partition, Long lag
    ) {
        return new PartitionAssignmentState(
            "test-group",
            Optional.empty(),
            Optional.of("test-topic"),
            Optional.of(partition),
            Optional.empty(),
            Optional.ofNullable(lag),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.empty()
        );
    }

    @Test
    void testNormalLagSummary() {
        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(
                assignment(0, 100L),
                assignment(1, 50L),
                assignment(2, 0L),
                assignment(3, 400L)
            )
        );

        assertEquals(4, summary.totalPartitions());
        assertEquals(4, summary.knownLagPartitions());
        assertEquals(0, summary.unknownLagPartitions());
        assertEquals(3, summary.laggingPartitions());

        assertEquals(OptionalLong.of(550L), summary.totalLag());
        assertEquals(OptionalDouble.of(137.5), summary.averageLag());
        assertEquals(OptionalLong.of(400L), summary.maxLag());
        assertEquals(
            Optional.of(new TopicPartition("test-topic", 3)),
            summary.maxLagPartition()
        );
    }

    @Test
    void testZeroLag() {
        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(assignment(0, 0L), assignment(1, 0L))
        );

        assertEquals(2, summary.totalPartitions());
        assertEquals(2, summary.knownLagPartitions());
        assertEquals(0, summary.laggingPartitions());
        assertEquals(OptionalLong.of(0L), summary.totalLag());
        assertEquals(OptionalDouble.of(0.0), summary.averageLag());
        assertEquals(OptionalLong.of(0L), summary.maxLag());
    }

    @Test
    void testMissingLag() {
        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(
                assignment(0, 100L),
                assignment(1, null),
                assignment(2, 200L)
            )
        );

        assertEquals(3, summary.totalPartitions());
        assertEquals(2, summary.knownLagPartitions());
        assertEquals(1, summary.unknownLagPartitions());
        assertEquals(2, summary.laggingPartitions());

        assertEquals(OptionalLong.of(300L), summary.totalLag());
        assertEquals(OptionalDouble.of(150.0), summary.averageLag());
        assertEquals(OptionalLong.of(200L), summary.maxLag());
    }

    @Test
    void testAllLagValuesMissing() {
        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(assignment(0, null), assignment(1, null))
        );

        assertEquals(2, summary.totalPartitions());
        assertEquals(0, summary.knownLagPartitions());
        assertEquals(2, summary.unknownLagPartitions());
        assertEquals(0, summary.laggingPartitions());

        assertEquals(OptionalLong.empty(), summary.totalLag());
        assertEquals(OptionalDouble.empty(), summary.averageLag());
        assertEquals(OptionalLong.empty(), summary.maxLag());
        assertEquals(Optional.empty(), summary.maxLagPartition());
    }

    @Test
    void testEmptyAssignments() {
        ConsumerLagSummary summary =
            ConsumerLagSummary.calculate(List.of());

        assertEquals(0, summary.totalPartitions());
        assertEquals(0, summary.knownLagPartitions());
        assertEquals(0, summary.unknownLagPartitions());
        assertEquals(0, summary.laggingPartitions());

        assertEquals(OptionalLong.empty(), summary.totalLag());
        assertEquals(OptionalDouble.empty(), summary.averageLag());
        assertEquals(OptionalLong.empty(), summary.maxLag());
        assertEquals(Optional.empty(), summary.maxLagPartition());
    }

    @Test
    void testPlaceholderRowExcluded() {
        PartitionAssignmentState placeholder =
            new PartitionAssignmentState(
                "test-group",
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.empty()
            );

        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(assignment(0, 100L), placeholder)
        );

        assertEquals(1, summary.totalPartitions());
        assertEquals(1, summary.knownLagPartitions());
        assertEquals(0, summary.unknownLagPartitions());
        assertEquals(1, summary.laggingPartitions());
        assertEquals(OptionalLong.of(100L), summary.totalLag());
    }

    @Test
    void testNegativeLag() {
        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(assignment(0, -10L), assignment(1, -5L))
        );

        assertEquals(2, summary.knownLagPartitions());
        assertEquals(0, summary.laggingPartitions());
        assertEquals(OptionalLong.of(-15L), summary.totalLag());
        assertEquals(OptionalDouble.of(-7.5), summary.averageLag());
        assertEquals(OptionalLong.of(-5L), summary.maxLag());
    }

    @Test
    void testMaximumLagTie() {
        ConsumerLagSummary summary = ConsumerLagSummary.calculate(
            List.of(assignment(0, 100L), assignment(1, 100L))
        );

        assertEquals(OptionalLong.of(100L), summary.maxLag());
        assertEquals(
            Optional.of(new TopicPartition("test-topic", 0)),
            summary.maxLagPartition()
        );
    }
}
