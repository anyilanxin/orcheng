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

import com.anyilanxin.orcheng.store.business.modules.activityinstance.MutableActivityInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.async.MutableAsyncRepository;
import com.anyilanxin.orcheng.store.business.modules.batch.MutableBatchRepository;
import com.anyilanxin.orcheng.store.business.modules.compensation.MutableCompensationEventRepository;
import com.anyilanxin.orcheng.store.business.modules.conditional.MutableConditionalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.delay.MutableDelayRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bpmnresource.MutableBpmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.bytearray.MutableByteArrayResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.deployment.MutableDeploymentRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.dmnresource.MutableDmnResourceRepository;
import com.anyilanxin.orcheng.store.business.modules.deployment.templatedefinition.MutableTemplateDefinitionRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.parallel.MutableDistributeParallelRepository;
import com.anyilanxin.orcheng.store.business.modules.distribute.serial.MutableDistributeSerialRepository;
import com.anyilanxin.orcheng.store.business.modules.historyarchive.MutableHistoryArchiveRepository;
import com.anyilanxin.orcheng.store.business.modules.historycleanup.MutableHistoryCleanupRepository;
import com.anyilanxin.orcheng.store.business.modules.incident.MutableIncidentRepository;
import com.anyilanxin.orcheng.store.business.modules.job.MutableJobRepository;
import com.anyilanxin.orcheng.store.business.modules.key.MutableKeyGeneratorRepository;
import com.anyilanxin.orcheng.store.business.modules.message.MutableMessageEventRepository;
import com.anyilanxin.orcheng.store.business.modules.position.MutableProcessedPositionRepository;
import com.anyilanxin.orcheng.store.business.modules.processinstance.MutableProcessInstanceRepository;
import com.anyilanxin.orcheng.store.business.modules.secret.SecretRepository;
import com.anyilanxin.orcheng.store.business.modules.signal.MutableSignalEventRepository;
import com.anyilanxin.orcheng.store.business.modules.sink.MutableSinkRepository;
import com.anyilanxin.orcheng.store.business.modules.stats.MutableBusinessStatsRepository;
import com.anyilanxin.orcheng.store.business.modules.timer.MutableTimerEventRepository;
import com.anyilanxin.orcheng.store.business.modules.usertask.MutableUserTaskRepository;
import com.anyilanxin.orcheng.store.business.modules.variable.MutableVariableRepository;

/**
 * 业务面可写仓储接口：各业务域写入能力聚合。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface MutableBusinessRepository {

  MutableActivityInstanceRepository instanceRepository();

  MutableAsyncRepository asyncRepository();

  MutableBatchRepository batchRepository();

  MutableDelayRepository delayRepository();

  SecretRepository secretRepository();

  MutableBpmnResourceRepository bpmnResourceRepository();

  MutableByteArrayResourceRepository byteArrayResourceRepository();

  MutableDeploymentRepository deploymentRepository();

  MutableDmnResourceRepository dmnResourceRepository();

  MutableTemplateDefinitionRepository templateDefinitionRepository();

  MutableDistributeParallelRepository distributeParallelRepository();

  MutableDistributeSerialRepository distributeSerialRepository();

  MutableSinkRepository sinkRepository();

  MutableBusinessStatsRepository businessStatsRepository();

  MutableHistoryCleanupRepository historyCleanupRepository();

  MutableHistoryArchiveRepository historyArchiveRepository();

  MutableIncidentRepository incidentRepository();

  MutableJobRepository jobRepository();

  MutableKeyGeneratorRepository keyGeneratorRepository();

  MutableMessageEventRepository messageEventRepository();

  MutableProcessedPositionRepository processedPositionRepository();

  MutableProcessInstanceRepository processInstanceRepository();

  MutableSignalEventRepository signalEventRepository();

  MutableConditionalEventRepository conditionalEventRepository();

  MutableCompensationEventRepository compensationEventRepository();

  MutableTimerEventRepository timerEventRepository();

  MutableUserTaskRepository userTaskRepository();

  MutableVariableRepository variableRepository();
}
