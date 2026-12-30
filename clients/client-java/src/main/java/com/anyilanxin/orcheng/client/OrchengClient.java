/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.client;

import com.anyilanxin.orcheng.client.command.conditional.evaluate.EvaluateConditionalCommand;
import com.anyilanxin.orcheng.client.command.decision.EvaluateDecisionCommand;
import com.anyilanxin.orcheng.client.command.deployment.DeleteResourceCommand;
import com.anyilanxin.orcheng.client.command.deployment.DeployResourceCommand;
import com.anyilanxin.orcheng.client.command.deployment.ListTemplatesCommand;
import com.anyilanxin.orcheng.client.command.expression.EvaluateExpressionCommand;
import com.anyilanxin.orcheng.client.command.incident.resolve.IncidentResolveCommand;
import com.anyilanxin.orcheng.client.command.job.ActivatedJob;
import com.anyilanxin.orcheng.client.command.job.UpdateRetriesJobCommandStep1;
import com.anyilanxin.orcheng.client.command.job.UpdateTimeoutJobCommandStep1;
import com.anyilanxin.orcheng.client.command.job.worker.JobClient;
import com.anyilanxin.orcheng.client.command.job.worker.JobWorkerBuilderStep1;
import com.anyilanxin.orcheng.client.command.message.correlation.MessageCorrelationCommand;
import com.anyilanxin.orcheng.client.command.processinstance.CancelProcessInstanceCommand;
import com.anyilanxin.orcheng.client.command.processinstance.CreateProcessInstanceCommand;
import com.anyilanxin.orcheng.client.command.processinstance.DeleteProcessInstanceHistoryCommand;
import com.anyilanxin.orcheng.client.command.processinstance.SetProcessInstanceDelegateCommand;
import com.anyilanxin.orcheng.client.command.processinstance.SetProcessInstanceStartUserCommand;
import com.anyilanxin.orcheng.client.command.secret.DeleteSecretCommand;
import com.anyilanxin.orcheng.client.command.secret.DeploySecretCommand;
import com.anyilanxin.orcheng.client.command.secret.GetSecretCommand;
import com.anyilanxin.orcheng.client.command.secret.ListSecretsCommand;
import com.anyilanxin.orcheng.client.command.signal.correlation.SignalCorrelationCommand;
import com.anyilanxin.orcheng.client.command.topology.TopologyCommand;
import com.anyilanxin.orcheng.client.command.usertask.assignee.AssignUserTaskCommand;
import com.anyilanxin.orcheng.client.command.usertask.cancel.CancelUserTaskCommand;
import com.anyilanxin.orcheng.client.command.usertask.claim.ClaimUserTaskCommand;
import com.anyilanxin.orcheng.client.command.usertask.complete.CompleteUserTaskCommand;
import com.anyilanxin.orcheng.client.command.usertask.delegateuser.SetUserTaskDelegateCommand;
import com.anyilanxin.orcheng.client.command.usertask.unclaim.UnclaimUserTaskCommand;
import com.anyilanxin.orcheng.client.command.variable.remove.RemoveVariableCommand;
import com.anyilanxin.orcheng.client.command.variable.update.UpdateVariableCommand;
import com.anyilanxin.orcheng.client.loadbalancer.GatewayServiceDiscoverClient;

/**
 * @author zxuanhong
 * @since 2026.9.0
 */
public interface OrchengClient extends AutoCloseable, JobClient, GatewayServiceDiscoverClient {
  @Override
  void close();

  /**
   * @return a orcheng client with default configuration values. In order to customize
   *     configuration, use the methods {@link #newClientBuilder()} or {@link
   *     #newClient(OrchengClientConfiguration)}. See {@link OrchengClientBuilder} for the
   *     configuration options and default values.
   */
  static OrchengClient newClient() {
    return newClientBuilder().build();
  }

  /**
   * @return a new {@link OrchengClient} using the provided configuration.
   */
  static OrchengClient newClient(final OrchengClientConfiguration configuration) {
    return new OrchengClientImpl(configuration);
  }

  /**
   * @return a builder to configure and create a new {@link OrchengClient}.
   */
  static OrchengClientBuilder newClientBuilder() {
    return new OrchengClientBuilderImpl();
  }

  /**
   * @return the client's configuration
   */
  OrchengClientConfiguration getConfiguration();

  /**
   * Command to deploy new resources, i.e. BPMN process models and DMN decision models.
   *
   * <pre>
   * orchengClient
   *  .newDeployCommand()
   *  .addResourceFile("~/wf/process1.bpmn")
   *  .addResourceFile("~/wf/process2.bpmn")
   *  .addResourceFile("~/dmn/decision.dmn")
   *  .send();
   * </pre>
   *
   * @return a builder for the command
   */
  DeployResourceCommand newDeployResourceCommand();

  /**
   * Command to delete a resource.
   *
   * <pre>
   * orchengClient
   *  .newDeleteResourceCommand(resourceKey)
   *  .send();
   * </pre>
   *
   * @param resourceKey the key of the resource
   * @return the builder for the command
   */
  DeleteResourceCommand newDeleteResourceCommand(long resourceKey);

  /**
   * Command to update the retries of a job.
   *
   * <pre>
   * long jobKey = ..;
   *
   * orchengClient
   *  .newUpdateRetriesCommand(jobKey)
   *  .retries(3)
   *  .send();
   * </pre>
   *
   * <p>If the given retries are greater than zero then this job will be picked up again by a job
   * worker. This will not close a related incident, which still has to be marked as resolved with
   *
   * @param jobKey the key of the job to update
   * @return a builder for the command
   */
  UpdateRetriesJobCommandStep1 newUpdateRetriesCommand(long jobKey);

  /**
   * Command to update the retries of a job.
   *
   * <pre>
   * IncidentResolveCommand job= ..;
   * orchengClient
   * .newUpdateRetriesCommand(job)
   * .retries(3)
   * .send();
   * </pre>
   *
   * <p>If the given retries are greater than zero then this job will be picked up again by a job
   * worker. This will not close a related incident, which still has to be marked as resolved with .
   *
   * @param job the activated job
   * @return a builder for the command
   */
  UpdateRetriesJobCommandStep1 newUpdateRetriesCommand(ActivatedJob job);

  /**
   * Command to update the timeout of a job.
   *
   * <pre>
   * long jobKey = ..;
   *
   * orchengClient
   *  .newUpdateTimeoutCommand(jobKey)
   *  .timeout(100)
   *  .send();
   * </pre>
   *
   * <p>Timeout value in millis is used to calculate a new job deadline. This will happen when the
   * command to update the timeline is processed. The timeout value will be added to the current
   * time then.
   *
   * @param jobKey the key of the job to update
   * @return a builder for the command
   */
  UpdateTimeoutJobCommandStep1 newUpdateTimeoutCommand(long jobKey);

  /**
   * Command to update the timeout of a job.
   *
   * <pre>
   * IncidentResolveCommand job= ..;
   *
   * orchengClient
   *  .newUpdateTimeoutCommand(job)
   *  .timeout(100)
   *  .send();
   * </pre>
   *
   * <p>Timeout value in millis is used to calculate a new job deadline. This will happen when the
   * command to update the timeline is processed. The timeout value will be added to the current
   * time then.
   *
   * @param job the activated job
   * @return a builder for the command
   */
  UpdateTimeoutJobCommandStep1 newUpdateTimeoutCommand(ActivatedJob job);

  /**
   * Registers a new job worker for jobs of a given type.
   *
   * <p>After registration, the broker activates available jobs and assigns them to this worker. It
   * then publishes them to the client. The given worker is called for every received job, works on
   * them and eventually completes them.
   *
   * <pre>
   * JobWorker worker = orchengClient
   *  .newWorker()
   *  .jobType("payment")
   *  .handler(paymentHandler)
   *  .open();
   *
   * ...
   * worker.close();
   * </pre>
   *
   * <p>Example JobHandler implementation:
   *
   * <pre>
   * public final class PaymentHandler implements JobHandler
   * {
   *   &#64;Override
   *   public void handle(JobClient client, JobEvent jobEvent)
   *   {
   *     String json = jobEvent.getVariables();
   *     // modify variables
   *
   *     client
   *      .newCompleteCommand()
   *      .event(jobEvent)
   *      .variables(json)
   *      .send();
   *   }
   * };
   * </pre>
   *
   * @return a builder for the worker registration
   */
  JobWorkerBuilderStep1 newWorker();

  /**
   * Command to deploy a secret. Deploying an existing name rotates its value and increments its
   * version.
   *
   * <pre>
   * orchengClient
   *  .newDeploySecretCommand("db-password", "s3cret")
   *  .tenantId("ACME")
   *  .send();
   * </pre>
   *
   * @param secretName the name of the secret, unique within the tenant
   * @param secretValue the secret value
   * @return the builder for the command
   */
  DeploySecretCommand newDeploySecretCommand(String secretName, String secretValue);

  /**
   * Command to delete a secret.
   *
   * <pre>
   * orchengClient
   *  .newDeleteSecretCommand("db-password")
   *  .tenantId("ACME")
   *  .send();
   * </pre>
   *
   * @param secretName the name of the secret to delete
   * @return the builder for the command
   */
  DeleteSecretCommand newDeleteSecretCommand(String secretName);

  /**
   * Request the value of a secret. A missing or deleted secret is reported via {@link
   * com.anyilanxin.orcheng.client.response.GetSecretResponse#isFound()} = false, not as an error.
   *
   * <pre>
   * GetSecretResponse secret = orchengClient
   *  .newGetSecretCommand("db-password")
   *  .tenantId("ACME")
   *  .send()
   *  .join();
   * </pre>
   *
   * @param secretName the name of the secret to fetch
   * @return the builder for the request
   */
  GetSecretCommand newGetSecretCommand(String secretName);

  /**
   * Request the secrets of a tenant. The response contains names and metadata only; secret values
   * are never listed.
   *
   * <pre>
   * ListSecretsResponse page = orchengClient
   *  .newListSecretsCommand()
   *  .tenantId("ACME")
   *  .send()
   *  .join();
   * </pre>
   *
   * @return the builder for the request
   */
  ListSecretsCommand newListSecretsCommand();

  /**
   * Lists deployed template resources (.template suffix, e.g. BPMN connector templates), latest
   * deployment first.
   *
   * <pre>
   * ListTemplatesResponse page = orchengClient
   *  .newListTemplatesCommand()
   *  .send()
   *  .join();
   * </pre>
   *
   * @return the builder for the request
   */
  ListTemplatesCommand newListTemplatesCommand();

  /**
   * Request the current cluster topology. Can be used to inspect which brokers are available at
   * which endpoint and which broker is the leader of which partition.
   *
   * <pre>
   * List&#60;BrokerInfo&#62; brokers = orchengClient
   *  .newTopologyRequest()
   *  .send()
   *  .join()
   *  .getBrokers();
   *
   *  InetSocketAddress address = broker.getSocketAddress();
   *
   *  List&#60;PartitionInfo&#62; partitions = broker.getPartitions();
   * </pre>
   *
   * @return the request where you must call {@code send()}
   */
  TopologyCommand newTopologyCommand();

  /**
   * 创建流程实例
   *
   * @return {@link CreateProcessInstanceCommand }
   */
  CreateProcessInstanceCommand newCreateProcessInstanceCommand();

  /**
   * 取消流程实例
   *
   * @return {@link CancelProcessInstanceCommand }
   */
  CancelProcessInstanceCommand newCancelProcessInstanceCommand();

  /** 修改流程实例发起人（离职交接，只改这一条实例）：新发起人随命令传递、不能为空；授权开启时须管理员 */
  SetProcessInstanceStartUserCommand newSetProcessInstanceStartUserCommand();

  /** 设置流程实例代办人（代为办理，不是委托）：代办人随命令传递、空串清空，引擎只改实例上的代办人、不改发起人 */
  SetProcessInstanceDelegateCommand newSetProcessInstanceDelegateCommand();

  /** 手动清空指定已完结历史流程实例的归档数据（用户触发） */
  DeleteProcessInstanceHistoryCommand newDeleteProcessInstanceHistoryCommand();

  /**
   * 完成用户任务
   *
   * @return {@link CompleteUserTaskCommand }
   */
  CompleteUserTaskCommand newCompleteUserTaskCommand();

  /**
   * 取消用户任务
   *
   * @return {@link CancelUserTaskCommand }
   */
  CancelUserTaskCommand newCancelUserTaskCommand();

  /** 签收用户任务（签收人由引擎从授权元数据操作人身份设置） */
  ClaimUserTaskCommand newClaimUserTaskCommand();

  /** 改派用户任务（管理员动作：新审批人随命令传递，admin 白名单校验在引擎侧） */
  AssignUserTaskCommand newAssignUserTaskCommand();

  /** 取消签收用户任务（仅清空签收人，签收人匹配校验在引擎侧） */
  UnclaimUserTaskCommand newUnclaimUserTaskCommand();

  /** 设置用户任务代办人（代为办理，不是委托）：代办人随命令传递、空串清空，引擎只改任务上的代办人、不改审批人； 未接入授权体系时供业务后端直接指定 */
  SetUserTaskDelegateCommand newSetUserTaskDelegateCommand();

  /**
   * 前加签（原任务冻结、加签归零解冻）
   *
   * @return {@link
   *     com.anyilanxin.orcheng.client.command.usertask.addsign.AddSignBeforeUserTaskCommand }
   */
  com.anyilanxin.orcheng.client.command.usertask.addsign.AddSignBeforeUserTaskCommand
      newAddSignBeforeUserTaskCommand();

  /**
   * 后加签预登记（完成前登记/追加，完成时按登记创建）
   *
   * @return {@link
   *     com.anyilanxin.orcheng.client.command.usertask.addsign.AddSignAfterUserTaskCommand }
   */
  com.anyilanxin.orcheng.client.command.usertask.addsign.AddSignAfterUserTaskCommand
      newAddSignAfterUserTaskCommand();

  /**
   * 关联消息
   *
   * @return {@link MessageCorrelationCommand }
   */
  MessageCorrelationCommand newMessageCorrelationCommand();

  /**
   * 关联信号
   *
   * @return {@link SignalCorrelationCommand }
   */
  SignalCorrelationCommand newSignalCorrelationCommand();

  /**
   * 评估条件开始事件（无状态独立求值，异步受理回执）
   *
   * @return {@link EvaluateConditionalCommand }
   */
  EvaluateConditionalCommand newEvaluateConditionalCommand();

  /**
   * 解决事故
   *
   * @param incidentId
   * @return {@link IncidentResolveCommand }
   */
  IncidentResolveCommand newIncidentResolveCommand(final long incidentId);

  /**
   * 变更变量
   *
   * @return {@link UpdateVariableCommand }
   */
  UpdateVariableCommand newVariableUpdateCommand();

  /**
   * 移除变量
   *
   * @return {@link RemoveVariableCommand }
   */
  RemoveVariableCommand newVariableRemoveCommand();

  /**
   * 表达式评估
   *
   * @return {@link EvaluateExpressionCommand }
   */
  EvaluateExpressionCommand newEvaluateExpressionCommand();

  /**
   * 独立决策评估（落盘持久化审计事件并返回结果与有界跟踪）
   *
   * @return {@link EvaluateDecisionCommand }
   */
  EvaluateDecisionCommand newEvaluateDecisionCommand();
}
