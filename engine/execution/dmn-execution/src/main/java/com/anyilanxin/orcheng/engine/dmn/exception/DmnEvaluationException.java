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

package com.anyilanxin.orcheng.engine.dmn.exception;

/** Exception thrown for errors during the evaluation of a decision. */
public class DmnEvaluationException extends DmnEngineException {

  private final String failedDecisionKey;

  public DmnEvaluationException(final String message, final Throwable cause) {
    this(null, message, cause);
  }

  public DmnEvaluationException(final String message) {
    this(null, message, null);
  }

  public DmnEvaluationException(final String failedDecisionKey, final String message) {
    this(failedDecisionKey, message, null);
  }

  public DmnEvaluationException(
      final String failedDecisionKey, final String message, final Throwable cause) {
    super(message, cause);
    this.failedDecisionKey = failedDecisionKey;
  }

  /** 失败发生时的决策节点 key（可为 null）。 */
  public String getFailedDecisionKey() {
    return failedDecisionKey;
  }
}
