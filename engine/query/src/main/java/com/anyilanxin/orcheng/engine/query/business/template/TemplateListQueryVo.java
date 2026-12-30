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
package com.anyilanxin.orcheng.engine.query.business.template;

/**
 * 已部署模版列表查询请求。
 *
 * @param partitionId 目标分区（任意分区——字节资源随部署分发全分区可得，消费方随机选）
 * @param tenantId 可选租户过滤，null 或空表示不过滤
 * @param afterResourceDefinitionId 分页游标（上一页末行资源定义 id，0 表示首页）
 * @param limit 页大小
 * @author zxuanhong
 * @since 2026.12.1
 */
public record TemplateListQueryVo(
    int partitionId, String tenantId, long afterResourceDefinitionId, int limit) {}
