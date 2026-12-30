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
package com.anyilanxin.connector.http.client;

import com.anyilanxin.connector.http.client.client.HttpClient;
import com.anyilanxin.connector.http.client.client.apache.CustomApacheHttpClient;
import com.anyilanxin.connector.http.client.mapper.HttpResponse;
import com.anyilanxin.connector.http.client.mapper.ResponseMapper;
import com.anyilanxin.connector.http.client.mapper.ResponseMappers;
import com.anyilanxin.connector.http.client.model.HttpClientRequest;
import com.anyilanxin.connector.http.client.model.HttpConnectorRequest;
import com.anyilanxin.connector.http.client.model.HttpConnectorResult;
import com.anyilanxin.connector.http.client.utils.HeadersHelper;
import com.anyilanxin.connector.http.client.utils.JsonHelper;
import org.apache.commons.lang3.StringUtils;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

/**
 * REST 连接器执行门面：把 {@link HttpConnectorRequest}（模板契约模型）转成执行请求交给 HTTP 客户端执行，再把响应映射回 {@link
 * HttpConnectorResult}；认证模型两侧同型直传， 无认证映射层。
 */
public class HttpExecutor {

  private final HttpClient httpClient;
  private final ObjectMapper objectMapper = HttpClientObjectMapperSupplier.getCopy();

  public HttpExecutor() {
    this(new CustomApacheHttpClient());
  }

  public HttpExecutor(HttpClient httpClient) {
    this.httpClient = httpClient;
  }

  /** 响应体映射：无 body 或空白体为 {@code null}；内容为合法 JSON 时解析为对象（保留 null 字段），否则原样字符串 */
  private final ResponseMapper<Object> responseMapper =
      raw -> {
        final String text = ResponseMappers.asString().apply(raw);
        if (StringUtils.isBlank(text)) {
          return null;
        }
        return JsonHelper.isJsonStringValid(text) ? readValueOrText(text) : text;
      };

  /** 执行连接器请求并返回连接器响应；非 2xx 状态由底层直接抛错 */
  public HttpConnectorResult execute(HttpConnectorRequest request) {
    final var clientRequest = toHttpClientRequest(request);
    final HttpResponse<Object> response = httpClient.execute(clientRequest, responseMapper);
    return new HttpConnectorResult(
        response.status(), HeadersHelper.flattenHeaders(response.headers()), response.entity());
  }

  /** 模板契约模型 → 执行模型（字段同构拷贝，认证直传） */
  public HttpClientRequest toHttpClientRequest(HttpConnectorRequest request) {
    final var clientRequest = new HttpClientRequest();
    clientRequest.setMethod(request.getMethod());
    clientRequest.setUrl(request.getUrl());
    clientRequest.setAuthentication(request.getAuthentication());
    clientRequest.setHeaders(request.getHeaders());
    clientRequest.setQueryParameters(request.getQueryParameters());
    clientRequest.setSkipEncoding(request.isSkipEncoding() ? "true" : "false");
    clientRequest.setFollowRedirects(request.isFollowRedirects());
    clientRequest.setConnectionTimeoutInSeconds(request.getConnectionTimeoutInSeconds());
    clientRequest.setReadTimeoutInSeconds(request.getReadTimeoutInSeconds());
    clientRequest.setBody(request.getBody());
    clientRequest.setIgnoreNullValues(request.isIgnoreNullValues());
    return clientRequest;
  }

  private Object readValueOrText(String text) {
    try {
      return objectMapper.readValue(text, Object.class);
    } catch (final JacksonException unused) {
      return text;
    }
  }
}
