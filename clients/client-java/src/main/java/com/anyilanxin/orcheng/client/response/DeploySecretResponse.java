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

import com.anyilanxin.orcheng.gateway.grpc.service.SecretServiceOuterClass;

public class DeploySecretResponse {

  private final long secretId;
  private final String secretName;
  private final int secretVersion;

  public DeploySecretResponse(final SecretServiceOuterClass.DeploySecretResponse response) {
    secretId = response.getSecretId();
    secretName = response.getSecretName();
    secretVersion = response.getSecretVersion();
  }

  /**
   * @return the global id of the deployed secret
   */
  public long getSecretId() {
    return secretId;
  }

  /**
   * @return the name of the deployed secret
   */
  public String getSecretName() {
    return secretName;
  }

  /**
   * @return the version after this deployment; redeploying the same name increments it
   */
  public int getSecretVersion() {
    return secretVersion;
  }
}
