/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/.
 *
 * Software distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.orcheng.engine.query.business.template;

/**
 * 已部署模版详情查询请求（任意分区可执行——字节资源随部署分发全分区可得，消费方随机选）。
 *
 * @param partitionId 目标分区
 * @param resourceDefinitionId 资源定义 id
 * @author zxuanhong
 * @since 2026.12.1
 */
public record TemplateDetailQueryVo(int partitionId, long resourceDefinitionId) {}
