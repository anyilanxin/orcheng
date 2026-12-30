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
package com.anyilanxin.orcheng.sink.rdbms.mapper;

import java.util.List;

/**
 * sink 使用的全部表定义。这里登记的是不带前缀的逻辑表名（变量注册与大小写渲染见 {@link TableName} 枚举）， 实际表名 = 按 {@code
 * tableNameCase}（默认大写）对「配置的 {@code tablePrefix} + 逻辑名」整条统一渲染。
 *
 * <p>设计取向：只存引擎记录里真实存在的字段；展示用的冗余（例如实例行上的流程定义名称）交给查询侧 JOIN，换取更小的写放大。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public final class Tables {

  public static final TableSpec PROCESS_DEFINITION =
      new TableSpec(
          "process_definition",
          List.of(
              "process_definition_id",
              "process_definition_key",
              "process_definition_name",
              "version",
              "version_tag",
              "history_time_to_live",
              "deployment_id",
              "resource_definition_id",
              "resource_name",
              "checksum",
              "starter_events",
              "candidate_starter_groups",
              "candidate_starter_users",
              "resource_content",
              "state",
              "shard_id",
              "extended_data"),
          List.of("process_definition_id"));

  public static final TableSpec PROCESS_INSTANCE =
      new TableSpec(
          "process_instance",
          List.of(
              "process_instance_id",
              "parent_process_instance_id",
              "root_process_instance_id",
              "business_key",
              "process_definition_id",
              "process_definition_key",
              "process_definition_name",
              "start_user_id",
              "delegate_user_id",
              "state",
              "start_time",
              "end_time",
              "duration",
              "revision",
              "shard_id"),
          List.of("process_instance_id"));

  public static final TableSpec ACTIVITY_INSTANCE =
      new TableSpec(
          "activity_instance",
          List.of(
              "activity_instance_id",
              "process_instance_id",
              "root_process_instance_id",
              "parent_activity_instance_id",
              "call_process_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "activity_definition_name",
              "activity_definition_type",
              "task_id",
              "assignee",
              "start_activity_definition_key",
              "start_activity_instance_id",
              "state",
              "incident_id",
              "sequence_counter",
              "start_time",
              "end_time",
              "duration",
              "revision",
              "shard_id"),
          List.of("activity_instance_id"));

  public static final TableSpec VARIABLE =
      new TableSpec(
          "variable",
          List.of(
              "scope_id",
              "name",
              "parent_scope_id",
              "process_instance_id",
              "process_definition_id",
              "value_json",
              "revision",
              "shard_id"),
          List.of("scope_id", "name"));

  public static final TableSpec USER_TASK =
      new TableSpec(
          "user_task",
          List.of(
              "task_id",
              "activity_instance_id",
              "process_instance_id",
              "business_key",
              "process_definition_id",
              "process_definition_key",
              "task_definition_key",
              "task_definition_name",
              "assignee",
              "owner",
              "delegate_user_id",
              "priority",
              "due_date",
              "follow_up_date",
              "state",
              "start_time",
              "end_time",
              "duration",
              "revision",
              "shard_id",
              "add_sign_role",
              "root_activity_instance_id",
              "add_sign_phase",
              "add_sign_mode",
              "add_sign_count",
              "add_sign_depth",
              "add_sign_allowed",
              "remaining_assignees",
              "after_sign_assignees"),
          List.of("task_id"));

  /**
   * 任务候选链接（一行一个候选）：候选人/候选组拆行存储，供「assignee 优先、候选次之」的按人可见性查询做精确集合匹配 （JSON
   * 数组列无法走索引且子串误伤）。任务事件到达时整任务刷新（先按 task_id 清空再落当前候选集）。
   */
  public static final TableSpec USER_TASK_CANDIDATE =
      new TableSpec(
          "user_task_candidate",
          List.of(
              "task_id", "process_instance_id", "candidate_type", "candidate_value", "shard_id"),
          List.of("task_id", "candidate_type", "candidate_value"));

  public static final TableSpec JOB =
      new TableSpec(
          "job",
          List.of(
              "job_id",
              "job_type",
              "job_kind",
              "state",
              "retries",
              "retry_backoff",
              "priority",
              "due_date",
              "lock_owner",
              "lock_expire_time",
              "process_instance_id",
              "activity_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "task_id",
              "incident_id",
              "denied_reason",
              "start_time",
              "end_time",
              "duration",
              "variables_json",
              "local_variables_json",
              "revision",
              "shard_id"),
          List.of("job_id"));

  public static final TableSpec INCIDENT =
      new TableSpec(
          "incident",
          List.of(
              "incident_id",
              "incident_type",
              "incident_message",
              "process_instance_id",
              "activity_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "task_id",
              "job_id",
              "related_value_type",
              "related_lifecycle",
              "state",
              "created_time",
              "resolved_time",
              "shard_id"),
          List.of("incident_id"));

  public static final TableSpec TIMER =
      new TableSpec(
          "timer",
          List.of(
              "timer_id",
              "due_date",
              "repetitions",
              "process_instance_id",
              "activity_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "timer_element_type",
              "timer_type",
              "timer_content",
              "state",
              "shard_id"),
          List.of("timer_id"));

  public static final TableSpec MESSAGE_SUBSCRIPTION =
      new TableSpec(
          "message_subscription",
          List.of(
              "message_subscription_id",
              "message_name",
              "message_type",
              "correlation_key",
              "process_instance_id",
              "activity_instance_id",
              "correlation_activity_instance_id",
              "correlation_process_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "state",
              "shard_id"),
          List.of("message_subscription_id"));

  public static final TableSpec SIGNAL_SUBSCRIPTION =
      new TableSpec(
          "signal_subscription",
          List.of(
              "signal_subscription_id",
              "signal_name",
              "signal_type",
              "process_instance_id",
              "activity_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "state",
              "shard_id"),
          List.of("signal_subscription_id"));

  public static final TableSpec CONDITIONAL_SUBSCRIPTION =
      new TableSpec(
          "conditional_subscription",
          List.of(
              "conditional_subscription_id",
              "subscription_type",
              "interrupting",
              "last_evaluated",
              "condition_expression",
              "process_instance_id",
              "activity_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "tenant_id",
              "state",
              "shard_id"),
          List.of("conditional_subscription_id"));

  public static final TableSpec COMPENSATION_SUBSCRIPTION =
      new TableSpec(
          "compensation_subscription",
          List.of(
              "compensation_subscription_id",
              "process_instance_id",
              "process_definition_id",
              "process_definition_key",
              "scope_activity_instance_id",
              "compensable_activity_instance_id",
              "compensable_activity_definition_key",
              "compensation_handler_id",
              "handler_type",
              "throw_activity_instance_id",
              "compensation_activity_instance_id",
              "completion_seq",
              "wait_for_completion",
              "cancel_rollback",
              "variables_json",
              "tenant_id",
              "state",
              "shard_id"),
          List.of("compensation_subscription_id"));

  /** 连接器模版等资源部署（.template 后缀统一资源）：只增不改，删除事件保留历史。 */
  public static final TableSpec TEMPLATE =
      new TableSpec(
          "template",
          List.of(
              "resource_definition_id",
              "deployment_id",
              "resource_name",
              "version",
              "tenant_id",
              "checksum",
              "template_content",
              "extended_data",
              "shard_id"),
          List.of("resource_definition_id"));

  public static final TableSpec DECISION_REQUIREMENT_DEFINITION =
      new TableSpec(
          "decision_requirement_definition",
          List.of(
              "decision_requirement_definition_id",
              "decision_requirement_definition_key",
              "decision_requirement_definition_name",
              "version",
              "deployment_id",
              "resource_definition_id",
              "resource_name",
              "checksum",
              "resource_content",
              "tenant_id",
              "state",
              "extended_data",
              "shard_id"),
          List.of("decision_requirement_definition_id"));

  public static final TableSpec DECISION_DEFINITION =
      new TableSpec(
          "decision_definition",
          List.of(
              "decision_definition_id",
              "decision_definition_key",
              "decision_definition_name",
              "version",
              "version_tag",
              "history_time_to_live",
              "decision_requirement_definition_id",
              "decision_requirement_definition_key",
              "deployment_id",
              "resource_definition_id",
              "resource_name",
              "checksum",
              "resource_content",
              "tenant_id",
              "state",
              "extended_data",
              "shard_id"),
          List.of("decision_definition_id"));

  public static final TableSpec DECISION_EVALUATION =
      new TableSpec(
          "decision_evaluation",
          List.of(
              "decision_evaluation_id",
              "decision_definition_id",
              "decision_definition_key",
              "decision_definition_name",
              "decision_definition_version",
              "decision_requirement_definition_id",
              "decision_requirement_definition_key",
              "decision_output_json",
              "evaluated_decisions_json",
              "trace_truncated",
              "state",
              "failed_decision_key",
              "evaluation_failure_message",
              "process_instance_id",
              "activity_instance_id",
              "process_definition_id",
              "process_definition_key",
              "activity_definition_key",
              "evaluation_time",
              "tenant_id",
              "shard_id"),
          List.of("decision_evaluation_id"));

  private Tables() {}

  /**
   * @return 本 sink 写入的全部业务表（顺序即清除顺序，定义表在前）
   */
  public static List<TableSpec> all() {
    return List.of(
        PROCESS_DEFINITION,
        TEMPLATE,
        PROCESS_INSTANCE,
        ACTIVITY_INSTANCE,
        VARIABLE,
        USER_TASK,
        USER_TASK_CANDIDATE,
        JOB,
        INCIDENT,
        TIMER,
        MESSAGE_SUBSCRIPTION,
        SIGNAL_SUBSCRIPTION,
        CONDITIONAL_SUBSCRIPTION,
        COMPENSATION_SUBSCRIPTION,
        DECISION_REQUIREMENT_DEFINITION,
        DECISION_DEFINITION,
        DECISION_EVALUATION);
  }
}
