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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ListSecretsResponse {

  private final List<SecretMetadata> secrets;
  private final String nextCursor;

  public ListSecretsResponse(final SecretServiceOuterClass.ListSecretsResponse response) {
    final List<SecretMetadata> rows = new ArrayList<>();
    for (final SecretServiceOuterClass.SecretMetadata metadata : response.getSecretsList()) {
      rows.add(
          new SecretMetadata(
              metadata.getSecretName(), metadata.getSecretVersion(), metadata.getUpdateTime()));
    }
    secrets = Collections.unmodifiableList(rows);
    nextCursor = response.getNextCursor().isEmpty() ? null : response.getNextCursor();
  }

  /**
   * @return one page of secret metadata; secret values are never part of a listing
   */
  public List<SecretMetadata> getSecrets() {
    return secrets;
  }

  /**
   * @return the cursor for the next page; null when all secrets are listed
   */
  public String getNextCursor() {
    return nextCursor;
  }

  /** Secret list row: name and metadata only. */
  public record SecretMetadata(String secretName, int secretVersion, long updateTime) {}
}
