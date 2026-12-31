/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.gateway.webapp.service;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.anyilanxin.orcheng.cluster.cluster.PartitionId;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.ExecutionRecordSerialize;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionBootstrapRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionConfigChangeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionRegisterRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionRemoveRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionScaleUpRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionFreezeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionInfoMetaRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionJoinRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionLeaveRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionResumeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionSinkPurgeRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionSinkRemoveRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.common.PartitionStopRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionBootstrapShardDataTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionBootstrapShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardDataTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionLeaveShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardDataTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.impl.record.command.partition.PartitionShardTransferRecord;
import com.anyilanxin.orcheng.protocol.admin.record.command.PartitionExecutionType;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import java.util.List;
import org.junit.jupiter.api.Test;

/** 防止新增 {@link PartitionExecutionType} 后遗漏 {@link WebappConsoleService#executionPartitionId} 解码分支。 */
class WebappConsoleServiceExecutionPayloadTest {

  @Test
  void shouldDecodePartitionIdForEveryExecutionType() {
    for (final PartitionExecutionType type : PartitionExecutionType.values()) {
      final int expectedPartitionId =
          switch (type) {
            case PARTITION_SCALE_UP, PARTITION_REMOVE, PARTITION_REGISTER -> 1;
            default -> 3;
          };
      final UnifiedRecordValue<?> payload =
          switch (type) {
            case BOOTSTRAP ->
                new PartitionBootstrapRecord()
                    .setPartitionMeta(
                        new PartitionInfoMetaRecord().setPartitionId(expectedPartitionId));
            case JOIN ->
                new PartitionJoinRecord()
                    .setPartitionMeta(
                        new PartitionInfoMetaRecord().setPartitionId(expectedPartitionId));
            case LEAVE -> new PartitionLeaveRecord().setPartitionId(expectedPartitionId);
            case STOP -> new PartitionStopRecord().setPartitionId(expectedPartitionId);
            case CONFIG_CHANGE ->
                new PartitionConfigChangeRecord().setPartitionId(expectedPartitionId);
            case FREEZE -> new PartitionFreezeRecord().setPartitionId(expectedPartitionId);
            case RESUME -> new PartitionResumeRecord().setPartitionId(expectedPartitionId);
            case BOOTSTRAP_SHARD_DATA_TRANSFER ->
                new PartitionBootstrapShardDataTransferRecord().setPartitionId(expectedPartitionId);
            case BOOTSTRAP_SHARD_TRANSFER ->
                new PartitionBootstrapShardTransferRecord().setPartitionId(expectedPartitionId);
            case LEAVE_SHARD_DATA_TRANSFER ->
                new PartitionLeaveShardDataTransferRecord().setPartitionId(expectedPartitionId);
            case LEAVE_SHARD_TRANSFER ->
                new PartitionLeaveShardTransferRecord()
                    .fromPartitionId(PartitionId.from("raft-partition", expectedPartitionId));
            case SHARD_DATA_TRANSFER ->
                new PartitionShardDataTransferRecord().setPartitionId(expectedPartitionId);
            case SHARD_TRANSFER ->
                new PartitionShardTransferRecord().setPartitionId(expectedPartitionId);
            case PARTITION_SCALE_UP ->
                new PartitionScaleUpRecord()
                    .setPartitionId(expectedPartitionId)
                    .setScaledUpPartitionId(4);
            case PARTITION_REMOVE ->
                new PartitionRemoveRecord()
                    .setPartitionId(expectedPartitionId)
                    .setRemovedPartitionId(4);
            case PARTITION_REGISTER ->
                new PartitionRegisterRecord()
                    .setPartitionId(expectedPartitionId)
                    .setRegisteredPartitionIds(List.of(2, 3, 4));
            case PARTITION_SINK_REMOVE ->
                new PartitionSinkRemoveRecord().setPartitionId(expectedPartitionId);
            case PARTITION_SINK_PURGE ->
                new PartitionSinkPurgeRecord().setPartitionId(expectedPartitionId);
          };
      final byte[] encoded = ExecutionRecordSerialize.encode(payload);
      assertEquals(
          expectedPartitionId,
          WebappConsoleService.executionPartitionId(encoded, type),
          "executionPartitionId mismatch for " + type);
    }
  }
}
