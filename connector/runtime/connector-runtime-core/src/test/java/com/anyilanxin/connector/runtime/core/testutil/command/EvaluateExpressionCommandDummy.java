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
package com.anyilanxin.connector.runtime.core.testutil.command;

import com.anyilanxin.orcheng.client.command.OrchengClientFutureImpl;
import com.anyilanxin.orcheng.client.command.expression.EvaluateExpressionCommand;
import com.anyilanxin.connector.runtime.core.testutil.response.EvaluateExpressionResponseDummy;
import java.io.InputStream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * Records every {@link EvaluateExpressionCommand} call and answers {@link #send()} with a response
 * whose result is produced by the given resolver applied to the last recorded expression.
 */
public class EvaluateExpressionCommandDummy implements EvaluateExpressionCommand {

  private final Function<String, Object> resultResolver;
  private final List<String> expressions = new ArrayList<>();
  private final List<String> tenantIds = new ArrayList<>();
  private final List<Long> scopeKeys = new ArrayList<>();
  private final List<Map<String, Object>> variablesList = new ArrayList<>();

  public EvaluateExpressionCommandDummy(Function<String, Object> resultResolver) {
    this.resultResolver = resultResolver;
  }

  public List<String> expressions() {
    return expressions;
  }

  public List<String> tenantIds() {
    return tenantIds;
  }

  public List<Long> scopeKeys() {
    return scopeKeys;
  }

  public List<Map<String, Object>> variablesList() {
    return variablesList;
  }

  @Override
  public EvaluateExpressionCommand expression(String expression) {
    expressions.add(expression);
    return this;
  }

  @Override
  public EvaluateExpressionCommand tenantId(String tenantId) {
    tenantIds.add(tenantId);
    return this;
  }

  @Override
  public EvaluateExpressionCommand scopeKey(Long scopeKey) {
    scopeKeys.add(scopeKey);
    return this;
  }

  @Override
  public EvaluateExpressionCommand variables(String variables) {
    return this;
  }

  @Override
  public EvaluateExpressionCommand variables(Object variables) {
    return this;
  }

  @Override
  public EvaluateExpressionCommand variables(InputStream variables) {
    return this;
  }

  @Override
  public EvaluateExpressionCommand variables(Map<String, Object> variables) {
    variablesList.add(variables);
    return this;
  }

  @Override
  public EvaluateExpressionCommand variable(String key, Object value) {
    return this;
  }

  @Override
  public EvaluateExpressionCommand requestTimeout(Duration requestTimeout) {
    return this;
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  @Override
  public OrchengClientFutureImpl send() {
    Object result = resultResolver.apply(expressions.getLast());
    OrchengClientFutureImpl future = new OrchengClientFutureImpl<>();
    future.complete(new EvaluateExpressionResponseDummy(result));
    return future;
  }
}
