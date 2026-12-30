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
package com.anyilanxin.orcheng.sink.rdbms.model;

import lombok.Getter;
import lombok.Setter;

/** 模版资源行模型（表列一一对应，映射层负责从资源定义记录填充）。 */
@Getter
@Setter
public class TemplateDbModel {

  private long resourceDefinitionId;
  private Long deploymentId;
  private String resourceName;
  private int version;
  private String tenantId;
  private String checksum;
  private String templateContent;
  private String extendedData;
  private Integer shardId;
}
