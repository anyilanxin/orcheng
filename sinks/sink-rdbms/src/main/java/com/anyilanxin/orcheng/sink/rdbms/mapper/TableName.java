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

import com.anyilanxin.orcheng.sink.rdbms.RdbmsSinkSettings.TableNameCase;
import java.util.Locale;
import java.util.function.BiConsumer;

/**
 * 数据库标识符登记枚举：每个常量声明 {@code 变量 key + 表名}（含 changelog 索引名与 Liquibase 簿记表）， 由 {@link
 * #registerAll(BiConsumer, String, TableNameCase)} 统一算出完整物理名（前缀与逻辑名整条按大小写策略渲染）后注入 MyBatis /
 * Liquibase 变量—— XML 里的标识符一律只写 {@code ${<变量key>}}，一个变量即完整表名，不存在前缀拼装。
 *
 * <p>新增表或索引时在此追加常量即可，变量注册零改动。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
public enum TableName {
  // 业务表
  PROCESS_DEFINITION("table.process_definition", "process_definition"),
  TEMPLATE("table.template", "template"),
  PROCESS_INSTANCE("table.process_instance", "process_instance"),
  ACTIVITY_INSTANCE("table.activity_instance", "activity_instance"),
  VARIABLE("table.variable", "variable"),
  USER_TASK("table.user_task", "user_task"),
  USER_TASK_CANDIDATE("table.user_task_candidate", "user_task_candidate"),
  JOB("table.job", "job"),
  INCIDENT("table.incident", "incident"),
  TIMER("table.timer", "timer"),
  MESSAGE_SUBSCRIPTION("table.message_subscription", "message_subscription"),
  SIGNAL_SUBSCRIPTION("table.signal_subscription", "signal_subscription"),
  CONDITIONAL_SUBSCRIPTION("table.conditional_subscription", "conditional_subscription"),
  COMPENSATION_SUBSCRIPTION("table.compensation_subscription", "compensation_subscription"),
  DECISION_REQUIREMENT_DEFINITION(
      "table.decision_requirement_definition", "decision_requirement_definition"),
  DECISION_DEFINITION("table.decision_definition", "decision_definition"),
  DECISION_EVALUATION("table.decision_evaluation", "decision_evaluation"),
  // sink 自身的导出位置表（不走 RowChange 路由，由 RdbmsSink 直接读写）
  POSITION("table.position", "position"),
  // changelog 索引（逻辑名须与 changesets 保持同步）
  IDX_PD_KEY("table.idx_pd_key", "idx_pd_key"),
  IDX_TEMPLATE_NAME("table.idx_template_name", "idx_template_name"),
  IDX_PI_ROOT("table.idx_pi_root", "idx_pi_root"),
  IDX_PI_PARENT("table.idx_pi_parent", "idx_pi_parent"),
  IDX_PI_DEFINITION("table.idx_pi_definition", "idx_pi_definition"),
  IDX_PI_DELEGATE_USER("table.idx_pi_delegate_user", "idx_pi_delegate_user"),
  IDX_AI_INSTANCE("table.idx_ai_instance", "idx_ai_instance"),
  IDX_AI_TASK("table.idx_ai_task", "idx_ai_task"),
  IDX_VAR_INSTANCE("table.idx_var_instance", "idx_var_instance"),
  IDX_UT_INSTANCE("table.idx_ut_instance", "idx_ut_instance"),
  IDX_UT_ASSIGNEE("table.idx_ut_assignee", "idx_ut_assignee"),
  IDX_UT_DELEGATE_USER("table.idx_ut_delegate_user", "idx_ut_delegate_user"),
  IDX_UCT_VALUE("table.idx_uct_value", "idx_uct_value"),
  IDX_UCT_INSTANCE("table.idx_uct_instance", "idx_uct_instance"),
  IDX_JOB_INSTANCE("table.idx_job_instance", "idx_job_instance"),
  IDX_JOB_STATE_DUE("table.idx_job_state_due", "idx_job_state_due"),
  IDX_INC_INSTANCE("table.idx_inc_instance", "idx_inc_instance"),
  IDX_TIMER_INSTANCE("table.idx_timer_instance", "idx_timer_instance"),
  IDX_TIMER_DUE("table.idx_timer_due", "idx_timer_due"),
  IDX_MS_INSTANCE("table.idx_ms_instance", "idx_ms_instance"),
  IDX_MS_NAME("table.idx_ms_name", "idx_ms_name"),
  IDX_SS_INSTANCE("table.idx_ss_instance", "idx_ss_instance"),
  IDX_SS_NAME("table.idx_ss_name", "idx_ss_name"),
  IDX_CS_INSTANCE("table.idx_cs_instance", "idx_cs_instance"),
  IDX_CS_DEF("table.idx_cs_def", "idx_cs_def"),
  IDX_COMP_INSTANCE("table.idx_comp_instance", "idx_comp_instance"),
  IDX_COMP_SCOPE("table.idx_comp_scope", "idx_comp_scope"),
  IDX_DRD_KEY("table.idx_drd_key", "idx_drd_key"),
  IDX_DD_KEY("table.idx_dd_key", "idx_dd_key"),
  IDX_DD_DRD("table.idx_dd_drd", "idx_dd_drd"),
  IDX_DE_DEFINITION("table.idx_de_definition", "idx_de_definition"),
  IDX_DE_DEF_KEY("table.idx_de_def_key", "idx_de_def_key"),
  IDX_DE_PI("table.idx_de_pi", "idx_de_pi"),
  IDX_DE_TENANT_TIME("table.idx_de_tenant_time", "idx_de_tenant_time"),
  // Liquibase 簿记表（不进 changelog，名称经 SchemaMigration 设置到 liquibase Database）
  DATABASECHANGELOG("table.databasechangelog", "databasechangelog"),
  DATABASECHANGELOGLOCK("table.databasechangeloglock", "databasechangeloglock");

  private final String variableKey;
  private final String logicalName;

  TableName(final String variableKey, final String logicalName) {
    this.variableKey = variableKey;
    this.logicalName = logicalName;
  }

  /** XML 里 {@code ${...}} 引用使用的完整变量 key */
  public String variableKey() {
    return variableKey;
  }

  /** 不带前缀的逻辑表名/索引名 */
  public String logicalName() {
    return logicalName;
  }

  /** 物理名 = 「前缀 + 逻辑名」整条按大小写策略统一渲染，保证标识符风格一致 */
  public String physicalName(final String prefix, final TableNameCase nameCase) {
    final String name = prefix + logicalName;
    return switch (nameCase) {
      case UPPER -> name.toUpperCase(Locale.ROOT);
      case LOWER -> name.toLowerCase(Locale.ROOT);
    };
  }

  /** 把全部标识符的完整物理名注册为变量：setter 接收 (变量key, 物理名)，适配 MyBatis 与 Liquibase 的参数容器。 */
  public static void registerAll(
      final BiConsumer<String, String> setter, final String prefix, final TableNameCase nameCase) {
    for (final TableName name : values()) {
      setter.accept(name.variableKey, name.physicalName(prefix, nameCase));
    }
  }
}
