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

public class GetSecretResponse {

  private final boolean found;
  private final String secretValue;
  private final int secretVersion;

  public GetSecretResponse(final SecretServiceOuterClass.GetSecretResponse response) {
    found = response.getFound();
    secretValue = response.getSecretValue();
    secretVersion = response.getSecretVersion();
  }

  /**
   * @return whether the secret exists; a deleted or unknown secret is reported here, not as an
   *     error
   */
  public boolean isFound() {
    return found;
  }

  /**
   * @return the secret value; empty when not found
   */
  public String getSecretValue() {
    return secretValue;
  }

  /**
   * @return the version of the returned value
   */
  public int getSecretVersion() {
    return secretVersion;
  }
}
