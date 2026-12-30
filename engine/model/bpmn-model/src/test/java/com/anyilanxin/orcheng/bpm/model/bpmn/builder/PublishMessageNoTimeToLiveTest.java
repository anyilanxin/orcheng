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
package com.anyilanxin.orcheng.bpm.model.bpmn.builder;

import static org.assertj.core.api.Assertions.assertThat;

import com.anyilanxin.orcheng.bpm.model.bpmn.builder.orcheng.PublishMessageBuilder;
import com.anyilanxin.orcheng.bpm.model.bpmn.instance.orcheng.OrchengPublishMessage;
import java.lang.reflect.Method;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

/** Phase 1 回归测试：纯同步 BPMN 2.0.2 模型中移除未使用的 OrchengPublishMessage.timeToLive。 */
class PublishMessageNoTimeToLiveTest {

  @Test
  void shouldNotExposeTimeToLiveOnOrchengPublishMessageOrBuilder() {
    final var publishMessageMethods =
        Arrays.stream(OrchengPublishMessage.class.getMethods()).map(Method::getName).toList();
    assertThat(publishMessageMethods).doesNotContain("getTimeToLive", "setTimeToLive");

    final var builderMethods =
        Arrays.stream(PublishMessageBuilder.class.getMethods()).map(Method::getName).toList();
    assertThat(builderMethods)
        .doesNotContain("orchengTimeToLive", "orchengTimeToLiveExpression");
  }
}
