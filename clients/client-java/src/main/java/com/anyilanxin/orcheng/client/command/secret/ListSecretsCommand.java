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
package com.anyilanxin.orcheng.client.command.secret;

import com.anyilanxin.orcheng.client.command.CommandWithTenantStep;
import com.anyilanxin.orcheng.client.command.FinalCommandStep;
import com.anyilanxin.orcheng.client.response.ListSecretsResponse;

public interface ListSecretsCommand
    extends CommandWithTenantStep<ListSecretsCommand>, FinalCommandStep<ListSecretsResponse> {

  /**
   * Sets the page size. The gateway applies its own default and maximum when unset or out of range.
   *
   * @param limit the page size
   * @return the builder for this command
   */
  ListSecretsCommand limit(int limit);

  /**
   * Resumes listing after the given secret name (the cursor of the previous page).
   *
   * @param afterSecretName the last secret name of the previous page; null or empty starts from the
   *     first page
   * @return the builder for this command
   */
  ListSecretsCommand afterSecretName(String afterSecretName);
}
