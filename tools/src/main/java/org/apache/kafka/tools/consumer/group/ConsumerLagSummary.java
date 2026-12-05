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

import java.util.Collection;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalLong;

record ConsumerLagSummary(
    int totalPartitions,
    int knownLagPartitions,
    int unknownLagPartitions,
    int laggingPartitions,
    OptionalLong totalLag,
    OptionalDouble averageLag,
    OptionalLong maxLag,
    Optional<TopicPartition> maxLagPartition
) {

    static ConsumerLagSummary calculate(
        Collection<PartitionAssignmentState> assignments
    ) {
        int totalPartitions = 0;
        int knownLagPartitions = 0;
        int unknownLagPartitions = 0;
        int laggingPartitions = 0;

        long totalLag = 0;
        long maxLag = Long.MIN_VALUE;
        TopicPartition maxLagPartition = null;

        for (PartitionAssignmentState assignment : assignments) {
            // Ignore placeholder rows without an actual partition.
            if (assignment.topic().isEmpty()
                || assignment.partition().isEmpty()) {
                continue;
            }

            totalPartitions++;

            // Missing lag must not be treated as zero.
            if (assignment.lag().isEmpty()) {
                unknownLagPartitions++;
                continue;
            }

            long lag = assignment.lag().get();

            knownLagPartitions++;
            totalLag += lag;

            if (lag > 0) {
                laggingPartitions++;
            }

            if (maxLagPartition == null || lag > maxLag) {
                maxLag = lag;
                maxLagPartition = new TopicPartition(
                    assignment.topic().get(),
                    assignment.partition().get()
                );
            }
        }

        boolean hasKnownLag = knownLagPartitions > 0;

        return new ConsumerLagSummary(
            totalPartitions,
            knownLagPartitions,
            unknownLagPartitions,
            laggingPartitions,
            hasKnownLag
                ? OptionalLong.of(totalLag)
                : OptionalLong.empty(),
            hasKnownLag
                ? OptionalDouble.of(
                    (double) totalLag / knownLagPartitions)
                : OptionalDouble.empty(),
            hasKnownLag
                ? OptionalLong.of(maxLag)
                : OptionalLong.empty(),
            Optional.ofNullable(maxLagPartition)
        );
    }
}
