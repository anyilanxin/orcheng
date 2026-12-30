/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.bpm.model.xml.testmodel.instance;

import static com.anyilanxin.orcheng.bpm.model.xml.testmodel.TestModelConstants.MODEL_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.anyilanxin.orcheng.bpm.model.xml.Model;
import com.anyilanxin.orcheng.bpm.model.xml.impl.ModelImpl;
import com.anyilanxin.orcheng.bpm.model.xml.impl.ModelInstanceImpl;
import com.anyilanxin.orcheng.bpm.model.xml.instance.ModelElementInstance;
import com.anyilanxin.orcheng.bpm.model.xml.testmodel.TestModel;
import com.anyilanxin.orcheng.bpm.model.xml.testmodel.TestModelParser;
import com.anyilanxin.orcheng.bpm.model.xml.type.ModelElementType;
import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.Test;

/**
 * 验证运行期 registerGenericType 不再修改共享 ModelImpl/ModelBuilderImpl（ENG-P0-31）。
 */
public class GenericTypeConcurrencyTest {

  @Test
  public void testSharedModelIsImmutableAndDoesNotLeakGenericTypes() throws Exception {
    final Model sharedModel = TestModel.getTestModel();
    final int baselineSize = sharedModel.getTypes().size();
    final ModelElementType baselineBaseType = sharedModel.getType(ModelElementInstance.class);

    assertThatThrownBy(
            () ->
                TestModel.getModelBuilder()
                    .defineGenericType("shouldFail", "http://example.com/ns"))
        .isInstanceOf(IllegalStateException.class);
    assertThatThrownBy(
            () ->
                ((ModelImpl) sharedModel)
                    .registerType(baselineBaseType, ModelElementInstance.class))
        .isInstanceOf(IllegalStateException.class);

    final String extNs = "http://example.com/ext";
    final TestModelParser parser = new TestModelParser();
    final int threads = 8;
    final int iterationsPerThread = 200;
    final ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      final List<Callable<Void>> tasks = new ArrayList<>();
      for (int t = 0; t < threads; t++) {
        final int threadId = t;
        tasks.add(
            () -> {
              for (int i = 0; i < iterationsPerThread; i++) {
                final String tag = "customExt_" + threadId + "_" + i;
                final String xml =
                    "<animals xmlns=\""
                        + MODEL_NAMESPACE
                        + "\" xmlns:ext=\""
                        + extNs
                        + "\"><ext:"
                        + tag
                        + "/></animals>";
                final ModelInstanceImpl instance =
                    (ModelInstanceImpl)
                        parser.parseModelFromStream(
                            new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
                final ModelElementInstance element =
                    instance.getDocumentElement().getUniqueChildElementByNameNs(extNs, tag);
                assertThat(element).isNotNull();
                assertThat(element.getElementType().getTypeName()).isEqualTo(tag);
                assertThat(instance.getModel().getType(ModelElementInstance.class))
                    .isSameAs(baselineBaseType);
                // 同一实例内重复获取复用缓存
                final ModelElementType again = instance.registerGenericType(extNs, tag);
                assertThat(again).isSameAs(element.getElementType());
              }
              return null;
            });
      }
      final List<Future<Void>> futures = pool.invokeAll(tasks);
      for (final Future<Void> future : futures) {
        future.get();
      }
    } finally {
      pool.shutdownNow();
    }

    assertThat(sharedModel.getTypes()).hasSize(baselineSize);
    assertThat(sharedModel.getType(ModelElementInstance.class)).isSameAs(baselineBaseType);
  }
}
