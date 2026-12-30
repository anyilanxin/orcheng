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
package com.anyilanxin.orcheng.client.response;

import com.anyilanxin.orcheng.gateway.grpc.service.DeploymentServiceOuterClass;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class ListTemplatesResponse {

  private final List<DeployedTemplate> templates;
  private final Long nextCursor;

  public ListTemplatesResponse(final DeploymentServiceOuterClass.ListTemplatesResponse response) {
    final List<DeployedTemplate> rows = new ArrayList<>();
    for (final DeploymentServiceOuterClass.DeployedTemplate template :
        response.getTemplatesList()) {
      rows.add(
          new DeployedTemplate(
              template.getResourceDefinitionId(),
              template.getDeploymentId(),
              template.getResourceName(),
              template.getVersion(),
              template.getTenantId(),
              template.getContent(),
              template.getExtendedDataMap()));
    }
    templates = Collections.unmodifiableList(rows);
    nextCursor = response.getNextCursor() == 0 ? null : response.getNextCursor();
  }

  /**
   * @return one page of deployed templates, latest deployment first
   */
  public List<DeployedTemplate> getTemplates() {
    return templates;
  }

  /**
   * @return the cursor for the next page; null when all templates are listed
   */
  public Long getNextCursor() {
    return nextCursor;
  }

  /** Deployed template row: resource metadata plus UTF-8 JSON content. */
  public record DeployedTemplate(
      long resourceDefinitionId,
      long deploymentId,
      String resourceName,
      int version,
      String tenantId,
      String content,
      Map<String, String> extendedData) {}
}
