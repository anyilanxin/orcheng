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
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.engine.dmn;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.anyilanxin.orcheng.bpm.model.dmn.Dmn;
import com.anyilanxin.orcheng.bpm.model.dmn.DmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.dmn.DmnValidator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.DmnTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.Variables;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.impl.IntegerDataTypeTransformer;
import com.anyilanxin.orcheng.bpm.parse.dmn.type.impl.LongDataTypeTransformer;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnHitPolicyException;
import com.anyilanxin.orcheng.engine.dmn.hitpolicy.DefaultHitPolicyHandlerRegistry;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * DMN 执行与解析加固回归测试：覆盖 DRG/BKM 防环、通配符 "-"、PRIORITY/OUTPUT_ORDER、 COLLECT_SUM/MIN/MAX/COUNT、
 * FIRST 短路、ANY 数值跨类型判等、工厂隔离、结果不可变与空键语义、数值转换溢出保护。
 */
class DmnHardeningRegressionTest {

  private static final String DMN_NS = "https://www.omg.org/spec/DMN/20191111/MODEL/";

  private static DmnDecisionRequirementsGraph parse(final String xml) {
    final DmnModelInstance model =
        Dmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    return new DmnTransformer(ScriptEngineFactory.createScriptEngine()).transformDefinitions(model);
  }

  private static String wrapDmn(final String body) {
    return """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="%s" id="defs" name="defs" namespace="http://orcheng.test/dmn">
        %s
        </definitions>
        """
        .formatted(DMN_NS, body);
  }

  @Test
  void factoryGetInstanceReturnsFreshIsolatedInstance() {
    final DmnEngineFactory f1 = DmnEngineFactory.getInstance();
    final DmnEngineFactory f2 = DmnEngineFactory.getInstance();
    assertNotSame(f1, f2);
    f1.returnBlankTableOutputAsNull(true);
    assertNotSame(f1.build(), f2.build());
  }

  @Test
  void drgCycleDetectedByValidatorAndEvaluator() {
    final String xml =
        wrapDmn(
            """
            <decision id="d1" name="D1">
              <informationRequirement id="ir1">
                <requiredDecision href="#d2"/>
              </informationRequirement>
              <decisionTable id="t1" hitPolicy="UNIQUE">
                <output id="o1" name="out" typeRef="string"/>
                <rule id="r1"><outputEntry id="oe1"><text>"a"</text></outputEntry></rule>
              </decisionTable>
            </decision>
            <decision id="d2" name="D2">
              <informationRequirement id="ir2">
                <requiredDecision href="#d1"/>
              </informationRequirement>
              <decisionTable id="t2" hitPolicy="UNIQUE">
                <output id="o2" name="out2" typeRef="string"/>
                <rule id="r2"><outputEntry id="oe2"><text>"b"</text></outputEntry></rule>
              </decisionTable>
            </decision>
            """);
    final DmnModelInstance model =
        Dmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    assertNotNull(new DmnValidator().validate(model));

    final DmnDecisionRequirementsGraph drg = parse(xml);
    final DmnEngine engine = DmnEngineFactory.getInstance().build();
    assertThrows(
        DmnEvaluationException.class, () -> engine.evaluateDecision(drg, "d1", Map::of));
  }

  @Test
  void wildcardDashAndFirstShortCircuitWork() {
    final String xml =
        wrapDmn(
            """
            <decision id="d1" name="D1">
              <decisionTable id="t1" hitPolicy="FIRST">
                <input id="i1">
                  <inputExpression id="ie1" typeRef="integer"><text>divisor</text></inputExpression>
                </input>
                <output id="o1" name="result" typeRef="integer"/>
                <rule id="r1">
                  <inputEntry id="e1"><text>0</text></inputEntry>
                  <outputEntry id="oe1"><text>42</text></outputEntry>
                </rule>
                <rule id="r2">
                  <inputEntry id="e2"><text>-</text></inputEntry>
                  <outputEntry id="oe2"><text>100 / divisor</text></outputEntry>
                </rule>
              </decisionTable>
            </decision>
            """);
    final DmnDecisionRequirementsGraph drg = parse(xml);
    final DmnEngine engine = DmnEngineFactory.getInstance().build();
    final DmnDecisionResult result =
        engine.evaluateDecision(drg, "d1", () -> Map.of("divisor", 0));
    assertEquals(42, (Integer) result.getSingleResult().getEntry("result"));
  }

  @Test
  void priorityAndOutputOrderUseDeclaredOutputValues() {
    final String priorityXml =
        wrapDmn(
            """
            <decision id="p1" name="P1">
              <decisionTable id="t1" hitPolicy="PRIORITY">
                <input id="i1">
                  <inputExpression id="ie1" typeRef="integer"><text>score</text></inputExpression>
                </input>
                <output id="o1" name="tier" typeRef="string">
                  <outputValues id="ov1"><text>"HIGH","MEDIUM","LOW"</text></outputValues>
                </output>
                <rule id="r1">
                  <inputEntry id="e1"><text>-</text></inputEntry>
                  <outputEntry id="oe1"><text>"LOW"</text></outputEntry>
                </rule>
                <rule id="r2">
                  <inputEntry id="e2"><text>-</text></inputEntry>
                  <outputEntry id="oe2"><text>"HIGH"</text></outputEntry>
                </rule>
              </decisionTable>
            </decision>
            """);
    final DmnEngine engine = DmnEngineFactory.getInstance().build();
    final DmnDecisionResult priorityResult =
        engine.evaluateDecision(parse(priorityXml), "p1", () -> Map.of("score", 50));
    assertEquals("HIGH", priorityResult.getSingleResult().getEntry("tier"));

    final String orderXml = priorityXml.replace("PRIORITY", "OUTPUT ORDER");
    final DmnDecisionResult orderResult =
        engine.evaluateDecision(parse(orderXml), "p1", () -> Map.of("score", 50));
    assertEquals(
        List.of("HIGH", "LOW"),
        orderResult.getResultList().stream().map(m -> m.get("tier")).toList());
  }

  @Test
  void collectSumUntypedNumberAndCountZeroMatchPreserveOutputName() {
    final String sumXml =
        wrapDmn(
            """
            <decision id="s1" name="S1">
              <decisionTable id="t1" hitPolicy="COLLECT" aggregation="SUM">
                <input id="i1">
                  <inputExpression id="ie1" typeRef="boolean"><text>flag</text></inputExpression>
                </input>
                <output id="o1" name="total" typeRef="number"/>
                <rule id="r1">
                  <inputEntry id="e1"><text>true</text></inputEntry>
                  <outputEntry id="oe1"><text>0.1</text></outputEntry>
                </rule>
                <rule id="r2">
                  <inputEntry id="e2"><text>true</text></inputEntry>
                  <outputEntry id="oe2"><text>0.2</text></outputEntry>
                </rule>
              </decisionTable>
            </decision>
            """);
    final DmnEngine engine = DmnEngineFactory.getInstance().build();
    final DmnDecisionResult sumResult =
        engine.evaluateDecision(parse(sumXml), "s1", () -> Map.of("flag", true));
    final Object total = sumResult.getSingleResult().getEntry("total");
    assertNotNull(total);
    assertEquals(0, new BigDecimal("0.3").compareTo(new BigDecimal(total.toString())));

    final String countXml =
        wrapDmn(
            """
            <decision id="c1" name="C1">
              <decisionTable id="t1" hitPolicy="COLLECT" aggregation="COUNT">
                <input id="i1">
                  <inputExpression id="ie1" typeRef="boolean"><text>flag</text></inputExpression>
                </input>
                <output id="o1" name="cnt" typeRef="integer"/>
                <rule id="r1">
                  <inputEntry id="e1"><text>true</text></inputEntry>
                  <outputEntry id="oe1"><text>1</text></outputEntry>
                </rule>
              </decisionTable>
            </decision>
            """);
    final DmnDecisionResult countResult =
        engine.evaluateDecision(parse(countXml), "c1", () -> Map.of("flag", false));
    assertEquals(0, (Integer) countResult.getSingleResult().getEntry("cnt"));
    assertTrue(countResult.getSingleResult().containsKey("cnt"));
  }

  @Test
  void anyHitPolicyTreatsMixedNumericTypesAsEqual() {
    final String xml =
        wrapDmn(
            """
            <decision id="a1" name="A1">
              <decisionTable id="t1" hitPolicy="ANY">
                <output id="o1" name="val"/>
                <rule id="r1"><outputEntry id="oe1"><text>1</text></outputEntry></rule>
                <rule id="r2"><outputEntry id="oe2"><text>1.0</text></outputEntry></rule>
              </decisionTable>
            </decision>
            """);
    final DmnEngine engine = DmnEngineFactory.getInstance().build();
    final DmnDecisionResult result = engine.evaluateDecision(parse(xml), "a1", Map::of);
    assertNotNull(result.getSingleResult().getEntry("val"));
  }

  @Test
  void resultEntriesAbsentKeyReturnsNullAndMapIsUnmodifiable() {
    final DmnDecisionResultEntriesImpl entries = new DmnDecisionResultEntriesImpl();
    entries.putValue("k", Variables.integerValue(7));
    assertNull(entries.getEntry("missing"));
    assertThrows(
        UnsupportedOperationException.class, () -> entries.getEntryMapTyped().put("x", null));
    assertThrows(UnsupportedOperationException.class, () -> entries.keySet().clear());
  }

  @Test
  void numericTransformersRejectOverflowAndFractionalPrecisionLoss() {
    final LongDataTypeTransformer longTx = new LongDataTypeTransformer();
    final IntegerDataTypeTransformer intTx = new IntegerDataTypeTransformer();
    assertThrows(
        IllegalArgumentException.class,
        () -> longTx.transform(new BigDecimal("9223372036854775808")));
    assertThrows(
        IllegalArgumentException.class,
        () -> longTx.transform(new BigDecimal("9007199254740993.5")));
    assertThrows(
        IllegalArgumentException.class, () -> intTx.transform(new BigDecimal("2147483648")));
  }

  @Test
  void hitPolicyRegistryInstancesAreIsolated() {
    final DefaultHitPolicyHandlerRegistry r1 = new DefaultHitPolicyHandlerRegistry();
    final DefaultHitPolicyHandlerRegistry r2 = new DefaultHitPolicyHandlerRegistry();
    assertNotSame(r1, r2);
    assertThrows(
        DmnHitPolicyException.class,
        () -> {
          final String bad =
              wrapDmn(
                  """
                  <decision id="p1" name="P1">
                    <decisionTable id="t1" hitPolicy="PRIORITY">
                      <output id="o1" name="tier" typeRef="string"/>
                      <rule id="r1"><outputEntry id="oe1"><text>"LOW"</text></outputEntry></rule>
                    </decisionTable>
                  </decision>
                  """);
          DmnEngineFactory.getInstance().build().evaluateDecision(parse(bad), "p1", Map::of);
        });
  }
}
