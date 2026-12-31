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
package com.anyilanxin.orcheng.store.business;

import com.anyilanxin.orcheng.cluster.raft.partition.RaftPartitionShards;
import com.anyilanxin.orcheng.store.business.modules.activityinstance.ImmutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.async.ImmutableAsyncRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.ImmutableBatchRepository;
import com.anyilanxin.orcheng.store.business.modules.compensation.ImmutableCompensationEventRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.ImmutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.delay.ImmutableDelayRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.ImmutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.ImmutableByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.ImmutableDeploymentRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.ImmutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.ImmutableTemplateDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.ImmutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.serial.ImmutableDistributeSerialRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.ImmutableHistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.ImmutableHistoryCleanupRepository;
import com.anyilanxin.orcheng.store.business.modules.incident.ImmutableIncidentRepository;
import com.anyilanxin.orcheng.store.business.modules.job.ImmutableJobRepository;
import com.anyilanxin.orcheng.store.business.modules.key.ImmutableKeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.message.ImmutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.position.ImmutableProcessedPositionRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.ImmutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.secret.ImmutableSecretRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.ImmutableSignalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.sink.ImmutableSinkRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.ImmutableBusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.ImmutableTimerEventRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.ImmutableUserTaskRepository;
import com.anyilanxin.orcheng.store.business.modules.variable.ImmutableVariableRepository;

/**
 * 业务面只读仓储接口：各业务域查询能力聚合。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface ImmutableBusinessRepository {

  ImmutableActivityInstanceRepository instanceRepository();

  ImmutableAsyncRepository asyncRepository();

  ImmutableBatchRepository batchRepository();

  ImmutableDelayRepository delayRepository();

  ImmutableSecretRepository secretRepository();

  ImmutableBpmnResourceRepository bpmnResourceRepository();

  ImmutableByteArrayResourceRepository byteArrayResourceRepository();

  ImmutableDeploymentRepository deploymentRepository();

  ImmutableDmnResourceRepository dmnResourceRepository();

  ImmutableTemplateDefinitionRepository templateDefinitionRepository();

  ImmutableDistributeParallelRepository distributeParallelRepository();

  ImmutableDistributeSerialRepository distributeSerialRepository();

  ImmutableSinkRepository sinkRepository();

  ImmutableBusinessStatsRepository businessStatsRepository();

  /** 当前分区持有的分片视图（本分区分片 + 代理分片） */
  RaftPartitionShards partitionShards();

  /** 当前分区归属的全部分片 id（本分区分片 ∪ 代理分片，已去重升序），供分片级统计汇总使用 */
  int[] partitionShardIds();

  ImmutableHistoryCleanupRepository historyCleanupRepository();

  ImmutableHistoryArchiveRepository historyArchiveRepository();

  ImmutableIncidentRepository incidentRepository();

  ImmutableJobRepository jobRepository();

  ImmutableKeyGeneratorRepository keyGeneratorRepository();

  ImmutableMessageEventRepository messageEventRepository();

  ImmutableProcessedPositionRepository processedPositionRepository();

  ImmutableProcessInstanceRepository processInstanceRepository();

  ImmutableSignalEventRepository signalEventRepository();

  ImmutableConditionalEventRepository conditionalEventRepository();

  ImmutableCompensationEventRepository compensationEventRepository();

  ImmutableTimerEventRepository timerEventRepository();

  ImmutableUserTaskRepository userTaskRepository();

  ImmutableVariableRepository variableRepository();
}
