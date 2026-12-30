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
package com.anyilanxin.orcheng.client.command.deployment;

import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.response.ListTemplatesResponse;

public interface ListTemplatesCommand
    extends CommandWithTenantStep<ListTemplatesCommand>, FinalCommandStep<ListTemplatesResponse> {

  /**
   * Sets the page size. The gateway applies its own default (50) and maximum (200) when unset or
   * out of range.
   *
   * @param limit the page size
   * @return the builder for this command
   */
  ListTemplatesCommand limit(int limit);

  /**
   * Resumes listing after the given resource definition id (the cursor of the previous page).
   *
   * @param afterResourceDefinitionId the last resource definition id of the previous page; 0 starts
   *     from the first page
   * @return the builder for this command
   */
  ListTemplatesCommand afterResourceDefinitionId(long afterResourceDefinitionId);
}
