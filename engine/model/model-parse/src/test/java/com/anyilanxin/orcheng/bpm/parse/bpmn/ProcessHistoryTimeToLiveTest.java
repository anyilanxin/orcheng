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
package com.anyilanxin.orcheng.bpm.parse.bpmn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.bpm.model.bpmn.Bpmn;
import com.anyilanxin.orcheng.bpm.model.bpmn.BpmnModelInstance;
import com.anyilanxin.orcheng.bpm.model.bpmn.impl.BpmnModelConstants;
import com.anyilanxin.orcheng.bpm.parse.bpmn.element.BpmnProcess;
import com.anyilanxin.orcheng.bpm.parse.bpmn.transformation.BpmnTransformer;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * 流程定义 historyTimeToLive 默认 7 天与正整数校验测试。
 *
 * @author zxuanhong
 * @since 2026.9.0
 */
class ProcessHistoryTimeToLiveTest {

  private final BpmnValidator validator = new BpmnValidator(4096);
  private final BpmnTransformer transformer =
      BpmnFactory.createTransformer(BpmnFactory.createExpressionLanguage(null));

  @Test
  void shouldDefaultToSevenDaysWhenOmitted() {
    final BpmnModelInstance model = parse(bpmnWithTtl(null));
    assertNull(validator.validate(model), "未配置 TTL 时允许部署并走默认 7 天");
    final List<BpmnProcess> processes = transformer.transformDefinitions(model);
    assertEquals(1, processes.size());
    assertEquals(
        BpmnModelConstants.DEFAULT_HISTORY_TIME_TO_LIVE, processes.get(0).getHistoryTimeToLive());
  }

  @Test
  void shouldAcceptPositiveIntegerTtl() {
    final BpmnModelInstance model = parse(bpmnWithTtl("30"));
    assertNull(validator.validate(model));
    final List<BpmnProcess> processes = transformer.transformDefinitions(model);
    assertEquals(30, processes.get(0).getHistoryTimeToLive());
  }

  @Test
  void shouldRejectZeroNegativeAndNonNumericTtl() {
    for (final String invalid : List.of("0", "-1", "-7", "abc", "1.5")) {
      final BpmnModelInstance model = parse(bpmnWithTtl(invalid));
      final String err = validator.validate(model);
      assertNotNull(err, "非法 TTL 应在校验阶段拒绝: " + invalid);
      assertTrue(err.contains("History time to live"), "错误信息应指明字段: " + err);
      assertThrows(
          IllegalArgumentException.class,
          () -> transformer.transformDefinitions(model),
          "转换阶段同样应拒绝非法 TTL: " + invalid);
    }
  }

  private static BpmnModelInstance parse(final String xml) {
    return Bpmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
  }

  private static String bpmnWithTtl(final String ttl) {
    final String attr = ttl == null ? "" : " orcheng:historyTimeToLive=\"" + ttl + "\"";
    return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
        + "<bpmn:definitions xmlns:bpmn=\"http://www.omg.org/spec/BPMN/20100524/MODEL\""
        + " xmlns:orcheng=\""
        + BpmnModelConstants.ORCHENG_NS
        + "\" targetNamespace=\"http://bpmn.io/schema/bpmn\">"
        + "<bpmn:process id=\"ttl_proc\" isExecutable=\"true\""
        + attr
        + ">"
        + "<bpmn:startEvent id=\"start\"/>"
        + "<bpmn:endEvent id=\"end\"/>"
        + "<bpmn:sequenceFlow id=\"f1\" sourceRef=\"start\" targetRef=\"end\"/>"
        + "</bpmn:process></bpmn:definitions>";
  }
}
