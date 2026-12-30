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
package com.anyilanxin.orcheng.engine.dmn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.bpm.model.dmn.Dmn;
import com.anyilanxin.orcheng.bpm.model.dmn.DmnModelInstance;
import com.anyilanxin.orcheng.bpm.parse.dmn.DmnValidator;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecision;
import com.anyilanxin.orcheng.bpm.parse.dmn.element.DmnDecisionRequirementsGraph;
import com.anyilanxin.orcheng.bpm.parse.dmn.transformation.DmnTransformer;
import com.anyilanxin.orcheng.engine.dmn.exception.DmnEvaluationException;
import com.anyilanxin.orcheng.engine.script.ScriptEngineFactory;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** 覆盖 DMN 重构与契约对齐（元数据、BKM DecisionTable、DRD 传播、默认输出、严格校验、有界跟踪与指标）。 */
class DmnIntegrationRefactorTest {

  private final DmnTransformer transformer =
      new DmnTransformer(ScriptEngineFactory.createScriptEngine());
  private final DmnValidator validator = new DmnValidator();

  private DmnDecisionRequirementsGraph parseAndValidate(final String xml) {
    final DmnModelInstance model =
        Dmn.readModelFromStream(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    final String error = validator.validate(model);
    assertThat(error).as("DMN validation error").isNull();
    return transformer.transformDefinitions(model);
  }

  @Test
  void extractsDecisionMetadataAndRuleDescriptionAndEvaluatesWithTrace() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     xmlns:orcheng="http://anyilanxin.com/orcheng/schema/dmn/1.0"
                     id="defs_meta" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <decision id="d_tier" name="Tier Decision" orcheng:versionTag="v2.1" orcheng:historyTimeToLive="30">
            <variable id="v_tier" name="tierResult" typeRef="string"/>
            <decisionTable id="dt_tier" hitPolicy="FIRST">
              <input id="in_score" label="Score" orcheng:inputVariable="scoreVar">
                <inputExpression id="ie_score" typeRef="integer"><text>score</text></inputExpression>
                <inputValues id="iv_score"><text>[0..100]</text></inputValues>
              </input>
              <output id="out_tier" label="Tier" name="tier" typeRef="string">
                <outputValues id="ov_tier"><text>"GOLD","SILVER","BRONZE"</text></outputValues>
                <defaultOutputEntry id="doe_tier"><text>"BRONZE"</text></defaultOutputEntry>
              </output>
              <rule id="r1">
                <description>High score gold</description>
                <inputEntry id="ie1"><text>&gt;= 80</text></inputEntry>
                <outputEntry id="oe1"><text>"GOLD"</text></outputEntry>
              </rule>
              <rule id="r2">
                <description>Mid score silver</description>
                <inputEntry id="ie2"><text>[50..79]</text></inputEntry>
                <outputEntry id="oe2"><text>"SILVER"</text></outputEntry>
              </rule>
            </decisionTable>
          </decision>
        </definitions>
        """;

    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);
    final DmnDecision decision = drg.getDecision("d_tier");
    assertThat(decision.getVersionTag()).isEqualTo("v2.1");
    assertThat(decision.getHistoryTimeToLive()).isEqualTo(30);
    assertThat(decision.getVariableName()).isEqualTo("tierResult");

    final SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
    final DmnEngine engine = new DmnEngineFactory().meterRegistry(meterRegistry).build();

    // 命中 r1
    final DmnEvaluationOutcome hit = engine.evaluateDecisionWithTrace(drg, "d_tier", Map.of("score", 92));
    assertThat(hit.convertedResult()).isEqualTo("GOLD");
    assertThat(hit.traceTruncated()).isFalse();
    assertThat(hit.evaluatedDecisions()).hasSize(1);
    assertThat(hit.evaluatedDecisions().getFirst().matchedRules()).hasSize(1);
    assertThat(hit.evaluatedDecisions().getFirst().matchedRules().getFirst().ruleDescription())
        .isEqualTo("High score gold");
    assertThat(hit.evaluatedDecisions().getFirst().matchedRules().getFirst().ruleIndex())
        .isEqualTo(0);

    // 零命中走 <defaultOutputEntry>
    final DmnEvaluationOutcome fallback = engine.evaluateDecisionWithTrace(drg, "d_tier", Map.of("score", 20));
    assertThat(fallback.convertedResult()).isEqualTo("BRONZE");

    // A4 严格校验 <inputValues>
    assertThatThrownBy(() -> engine.evaluateDecisionWithTrace(drg, "d_tier", Map.of("score", 150)))
        .isInstanceOf(DmnEvaluationException.class)
        .satisfies(
            ex -> assertThat(((DmnEvaluationException) ex).getFailedDecisionKey()).isEqualTo("d_tier"));

    assertThat(meterRegistry.counter("dmn.decision.evaluations", "result", "success").count())
        .isEqualTo(2.0);
    assertThat(meterRegistry.counter("dmn.decision.evaluations", "result", "failure").count())
        .isEqualTo(1.0);
    assertThat(
            meterRegistry.get("dmn.decision.evaluations").meters().stream()
                .allMatch(m -> m.getId().getTag("decisionKey") == null))
        .isTrue();
  }

  @Test
  void strictlyRejectsOutputValuesViolationOnNonPriorityPolicy() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     id="defs_ov" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <decision id="d_ov" name="OV Decision">
            <decisionTable id="dt_ov" hitPolicy="UNIQUE">
              <input id="in1"><inputExpression id="ie1" typeRef="string"><text>k</text></inputExpression></input>
              <output id="out1" name="status" typeRef="string">
                <outputValues id="ov1"><text>"OK","DENY"</text></outputValues>
              </output>
              <rule id="r1">
                <inputEntry id="c1"><text>"a"</text></inputEntry>
                <outputEntry id="o1"><text>"UNKNOWN"</text></outputEntry>
              </rule>
            </decisionTable>
          </decision>
        </definitions>
        """;
    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);
    final DmnEngine engine = new DmnEngineFactory().build();
    assertThatThrownBy(() -> engine.evaluateDecisionWithTrace(drg, "d_ov", Map.of("k", "a")))
        .isInstanceOf(DmnEvaluationException.class)
        .hasMessageContaining("outputValues");
  }

  @Test
  void collectCountZeroMatchReturnsZeroEvenWithDefaultOutputEntry() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     id="defs_cnt" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <decision id="d_cnt" name="Count Decision">
            <decisionTable id="dt_cnt" hitPolicy="COLLECT" aggregation="COUNT">
              <input id="in1"><inputExpression id="ie1" typeRef="integer"><text>x</text></inputExpression></input>
              <output id="out1" name="cnt" typeRef="integer">
                <defaultOutputEntry id="doe1"><text>99</text></defaultOutputEntry>
              </output>
              <rule id="r1">
                <inputEntry id="c1"><text>&gt; 100</text></inputEntry>
                <outputEntry id="o1"><text>1</text></outputEntry>
              </rule>
            </decisionTable>
          </decision>
        </definitions>
        """;
    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);
    final DmnEngine engine = new DmnEngineFactory().build();
    final DmnEvaluationOutcome outcome = engine.evaluateDecisionWithTrace(drg, "d_cnt", Map.of("x", 1));
    assertThat(outcome.convertedResult()).isEqualTo(0);
  }

  @Test
  void evaluatesBkmWithDecisionTableAndUpstreamBkmVisibility() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     id="defs_bkm" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <businessKnowledgeModel id="bkm_base" name="Base Rate">
            <variable id="v_base" name="baseRate" typeRef="number"/>
            <encapsulatedLogic id="el_base">
              <formalParameter id="fp_lvl" name="level" typeRef="string"/>
              <decisionTable id="dt_base" hitPolicy="UNIQUE">
                <input id="in_lvl"><inputExpression id="ie_lvl" typeRef="string"><text>level</text></inputExpression></input>
                <output id="out_rate" name="rate" typeRef="integer"/>
                <rule id="rb1">
                  <inputEntry id="cb1"><text>"VIP"</text></inputEntry>
                  <outputEntry id="ob1"><text>20</text></outputEntry>
                </rule>
              </decisionTable>
            </encapsulatedLogic>
          </businessKnowledgeModel>
          <businessKnowledgeModel id="bkm_bonus" name="Bonus">
            <variable id="v_bonus" name="totalBonus" typeRef="integer"/>
            <encapsulatedLogic id="el_bonus">
              <formalParameter id="fp_extra" name="extra" typeRef="integer"/>
              <literalExpression id="le_bonus"><text>baseRate + extra</text></literalExpression>
            </encapsulatedLogic>
            <knowledgeRequirement id="kr_bkm">
              <requiredKnowledge href="#bkm_base"/>
            </knowledgeRequirement>
          </businessKnowledgeModel>
          <decision id="d_final" name="Final Bonus">
            <variable id="v_final" name="finalBonus" typeRef="integer"/>
            <knowledgeRequirement id="kr_d">
              <requiredKnowledge href="#bkm_bonus"/>
            </knowledgeRequirement>
            <literalExpression id="le_final"><text>totalBonus * 2</text></literalExpression>
          </decision>
        </definitions>
        """;
    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);
    final DmnEngine engine = new DmnEngineFactory().build();
    final DmnEvaluationOutcome outcome =
        engine.evaluateDecisionWithTrace(drg, "d_final", Map.of("level", "VIP", "extra", 5));
    assertThat(outcome.convertedResult()).isEqualTo(50);
  }

  @Test
  void propagatesOutputOrderListAndProtectsNamespaceKeys() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     id="defs_drd" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <decision id="d_tags" name="Tags">
            <variable id="v_tags" name="tagList"/>
            <decisionTable id="dt_tags" hitPolicy="OUTPUT ORDER">
              <input id="in_a"><inputExpression id="ie_a" typeRef="integer"><text>a</text></inputExpression></input>
              <output id="out_tag" name="tag" typeRef="string">
                <outputValues id="ov_tag"><text>"HIGH","LOW"</text></outputValues>
              </output>
              <rule id="r1">
                <inputEntry id="c1"><text>&gt; 0</text></inputEntry>
                <outputEntry id="o1"><text>"LOW"</text></outputEntry>
              </rule>
              <rule id="r2">
                <inputEntry id="c2"><text>&gt; 5</text></inputEntry>
                <outputEntry id="o2"><text>"HIGH"</text></outputEntry>
              </rule>
            </decisionTable>
          </decision>
          <decision id="d_summary" name="Summary">
            <variable id="v_summary" name="firstTag" typeRef="string"/>
            <informationRequirement id="ir1">
              <requiredDecision href="#d_tags"/>
            </informationRequirement>
            <literalExpression id="le_sum"><text>tagList[0]</text></literalExpression>
          </decision>
        </definitions>
        """;
    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);
    final DmnEngine engine = new DmnEngineFactory().build();
    final DmnEvaluationOutcome outcome = engine.evaluateDecisionWithTrace(drg, "d_summary", Map.of("a", 10));
    assertThat(outcome.convertedResult()).isEqualTo("HIGH");
    assertThat(outcome.evaluatedDecisions().getFirst().output()).isEqualTo(List.of("HIGH", "LOW"));
  }

  @Test
  void enforcesTraceTruncationAndMaxMatchedRulesGuards() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     id="defs_cap" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <decision id="d_cap" name="Cap">
            <decisionTable id="dt_cap" hitPolicy="COLLECT">
              <input id="in_x"><inputExpression id="ie_x" typeRef="integer"><text>x</text></inputExpression></input>
              <output id="out_y" name="y" typeRef="integer"/>
              <rule id="r1"><inputEntry id="c1"><text>&gt; 0</text></inputEntry><outputEntry id="o1"><text>1</text></outputEntry></rule>
              <rule id="r2"><inputEntry id="c2"><text>&gt; 0</text></inputEntry><outputEntry id="o2"><text>2</text></outputEntry></rule>
              <rule id="r3"><inputEntry id="c3"><text>&gt; 0</text></inputEntry><outputEntry id="o3"><text>3</text></outputEntry></rule>
            </decisionTable>
          </decision>
        </definitions>
        """;
    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);

    final DmnEngine truncEngine = new DmnEngineFactory().maxTracedRules(2).build();
    final DmnEvaluationOutcome outcome = truncEngine.evaluateDecisionWithTrace(drg, "d_cap", Map.of("x", 1));
    assertThat(outcome.traceTruncated()).isTrue();
    assertThat(outcome.evaluatedDecisions().getFirst().matchedRules()).hasSize(2);
    assertThat(outcome.convertedResult()).isEqualTo(List.of(1, 2, 3));

    final DmnEngine capEngine = new DmnEngineFactory().maxMatchedRules(2).build();
    assertThatThrownBy(() -> capEngine.evaluateDecisionWithTrace(drg, "d_cap", Map.of("x", 1)))
        .isInstanceOf(DmnEvaluationException.class)
        .hasMessageContaining("maxMatchedRules");
  }

  @Test
  void evaluatesMultiColumnAndCollectListBkmDecisionTables() {
    final String xml =
        """
        <?xml version="1.0" encoding="UTF-8"?>
        <definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/"
                     id="defs_bkm_multi" name="DRD" namespace="http://anyilanxin.com/orcheng/schema/dmn">
          <businessKnowledgeModel id="bkm_multi" name="Multi Output">
            <variable id="v_multi" name="tierInfo"/>
            <encapsulatedLogic id="el_multi">
              <formalParameter id="fp_m" name="score" typeRef="integer"/>
              <decisionTable id="dt_multi" hitPolicy="UNIQUE">
                <input id="in_m"><inputExpression id="ie_m" typeRef="integer"><text>score</text></inputExpression></input>
                <output id="om1" name="tier" typeRef="string"/>
                <output id="om2" name="discount" typeRef="integer"/>
                <rule id="rm1">
                  <inputEntry id="cm1"><text>&gt;= 80</text></inputEntry>
                  <outputEntry id="em1"><text>"GOLD"</text></outputEntry>
                  <outputEntry id="em2"><text>15</text></outputEntry>
                </rule>
              </decisionTable>
            </encapsulatedLogic>
          </businessKnowledgeModel>
          <businessKnowledgeModel id="bkm_tags" name="Collect Tags">
            <variable id="v_tags" name="bkmTags"/>
            <encapsulatedLogic id="el_tags">
              <formalParameter id="fp_t" name="score" typeRef="integer"/>
              <decisionTable id="dt_tags" hitPolicy="COLLECT">
                <input id="in_t"><inputExpression id="ie_t" typeRef="integer"><text>score</text></inputExpression></input>
                <output id="ot1" name="tag" typeRef="string"/>
                <rule id="rt1"><inputEntry id="ct1"><text>&gt;= 50</text></inputEntry><outputEntry id="et1"><text>"ELIGIBLE"</text></outputEntry></rule>
                <rule id="rt2"><inputEntry id="ct2"><text>&gt;= 80</text></inputEntry><outputEntry id="et2"><text>"VIP"</text></outputEntry></rule>
              </decisionTable>
            </encapsulatedLogic>
          </businessKnowledgeModel>
          <decision id="d_out" name="Out">
            <variable id="v_out" name="summary" typeRef="string"/>
            <knowledgeRequirement id="kr1"><requiredKnowledge href="#bkm_multi"/></knowledgeRequirement>
            <knowledgeRequirement id="kr2"><requiredKnowledge href="#bkm_tags"/></knowledgeRequirement>
            <literalExpression id="le_out"><text>tierInfo.tier + ":" + tierInfo.discount + ":" + string(count(bkmTags))</text></literalExpression>
          </decision>
        </definitions>
        """;
    final DmnDecisionRequirementsGraph drg = parseAndValidate(xml);
    final DmnEngine engine = new DmnEngineFactory().build();
    final DmnEvaluationOutcome outcome =
        engine.evaluateDecisionWithTrace(drg, "d_out", Map.of("score", 90));
    assertThat(outcome.convertedResult()).isEqualTo("GOLD:15:2");
  }
}
