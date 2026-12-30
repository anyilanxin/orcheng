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
package com.anyilanxin.connector.http.client.model;

import com.anyilanxin.connector.generator.java.annotation.FeelMode;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyCondition;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyConstraints;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyType;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHost;
import com.anyilanxin.connector.http.client.model.auth.HttpAuthentication;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import java.util.Map;

/**
 * REST 连接器请求模型（element-template 契约的载体）：字段集与 {@code http-json-connector.json}
 * 模板属性一一对应，字段声明顺序即模板属性顺序；{@link #authentication} 为判别式嵌套（{@link
 * HttpAuthentication}），子型字段注解生成各认证形态的条件属性。
 */
public class HttpConnectorRequest {

  /** 认证（判别式嵌套，模板生成 authentication.type 下拉与各子型条件属性）；校验级联进子型字段 */
  @Valid private HttpAuthentication authentication;

  @NotNull @TemplateProperty(
      group = "endpoint",
      label = "Method",
      defaultValue = "GET",
      constraints = @PropertyConstraints(notEmpty = true))
  private HttpMethod method;

  @NotBlank @Pattern(regexp = "^(=|(http://|https://|secrets|\\{\\{).*$)", message = "Must be a http(s) URL")
  @VerifiedHost(isUri = true)
  @TemplateProperty(
      group = "endpoint",
      label = "URL",
      feel = FeelMode.optional,
      constraints =
          @PropertyConstraints(
              notEmpty = true,
              pattern =
                  @TemplateProperty.Pattern(
                      value = "^(=|(http://|https://|secrets|\\{\\{).*$)",
                      message = "Must be a http(s) URL")))
  private String url;

  @TemplateProperty(
      group = "endpoint",
      label = "Headers",
      feel = FeelMode.required,
      optional = true,
      description = "Map of HTTP headers to add to the request")
  private Map<String, String> headers;

  @TemplateProperty(
      group = "endpoint",
      label = "Query parameters",
      feel = FeelMode.required,
      optional = true,
      description = "Map of query parameters to add to the request URL")
  private Map<String, String> queryParameters;

  @TemplateProperty(
      group = "endpoint",
      type = PropertyType.Hidden,
      label = "Skip URL encoding",
      optional = true,
      feel = FeelMode.disabled,
      description = "Skip the default URL decoding and encoding behavior")
  private Boolean skipEncoding;

  @TemplateProperty(
      group = "endpoint",
      label = "Follow redirects",
      feel = FeelMode.staticFeel,
      optional = false,
      defaultValue = "false",
      defaultValueType = TemplateProperty.DefaultValueType.Boolean,
      description =
          "If enabled, HTTP 3xx redirects will be followed automatically. Disabled by default.")
  private Boolean followRedirects;

  @TemplateProperty(
      group = "timeout",
      label = "Connection timeout in seconds",
      feel = FeelMode.staticFeel,
      optional = false,
      defaultValue = "20",
      defaultValueType = TemplateProperty.DefaultValueType.Number,
      description = "Defines the connection timeout in seconds, or 0 for an infinite timeout",
      constraints =
          @PropertyConstraints(
              notEmpty = true,
              pattern = @TemplateProperty.Pattern(value = "^\\d+$", message = "Must be a number")))
  private Integer connectionTimeoutInSeconds;

  @TemplateProperty(
      group = "timeout",
      label = "Read timeout in seconds",
      feel = FeelMode.staticFeel,
      optional = false,
      defaultValue = "20",
      defaultValueType = TemplateProperty.DefaultValueType.Number,
      description =
          "Timeout in seconds to read data from an established connection or 0 for an infinite timeout",
      constraints =
          @PropertyConstraints(
              notEmpty = true,
              pattern = @TemplateProperty.Pattern(value = "^\\d+$", message = "Must be a number")))
  private Integer readTimeoutInSeconds;

  @TemplateProperty(
      group = "payload",
      type = PropertyType.Text,
      label = "Request body",
      feel = FeelMode.optional,
      optional = true,
      description = "Payload to send with the request",
      condition =
          @PropertyCondition(
              property = "method",
              oneOf = {"POST", "PUT", "PATCH"}))
  private Object body;

  @TemplateProperty(
      group = "payload",
      label = "Ignore null values",
      feel = FeelMode.staticFeel,
      optional = false,
      defaultValue = "false",
      defaultValueType = TemplateProperty.DefaultValueType.Boolean,
      tooltip = "Null values will not be sent",
      condition =
          @PropertyCondition(
              property = "method",
              oneOf = {"POST", "PUT", "PATCH"}))
  private Boolean ignoreNullValues;

  /** 运行时行为开关：同 host 的 Set-Cookie 响应头聚合为单值——不进 element-template */
  @TemplateProperty(ignore = true)
  private Boolean groupSetCookieHeaders;

  public HttpAuthentication getAuthentication() {
    return authentication;
  }

  public void setAuthentication(HttpAuthentication authentication) {
    this.authentication = authentication;
  }

  public HttpMethod getMethod() {
    return method;
  }

  public void setMethod(HttpMethod method) {
    this.method = method;
  }

  public String getUrl() {
    return url;
  }

  public void setUrl(String url) {
    this.url = url;
  }

  public Map<String, String> getHeaders() {
    return headers;
  }

  public void setHeaders(Map<String, String> headers) {
    this.headers = headers;
  }

  public Map<String, String> getQueryParameters() {
    return queryParameters;
  }

  public void setQueryParameters(Map<String, String> queryParameters) {
    this.queryParameters = queryParameters;
  }

  public boolean isSkipEncoding() {
    return Boolean.TRUE.equals(skipEncoding);
  }

  public void setSkipEncoding(Boolean skipEncoding) {
    this.skipEncoding = skipEncoding;
  }

  public boolean isFollowRedirects() {
    return Boolean.TRUE.equals(followRedirects);
  }

  public void setFollowRedirects(Boolean followRedirects) {
    this.followRedirects = followRedirects;
  }

  public Integer getConnectionTimeoutInSeconds() {
    return connectionTimeoutInSeconds;
  }

  public void setConnectionTimeoutInSeconds(Integer connectionTimeoutInSeconds) {
    this.connectionTimeoutInSeconds = connectionTimeoutInSeconds;
  }

  public Integer getReadTimeoutInSeconds() {
    return readTimeoutInSeconds;
  }

  public void setReadTimeoutInSeconds(Integer readTimeoutInSeconds) {
    this.readTimeoutInSeconds = readTimeoutInSeconds;
  }

  public Object getBody() {
    return body;
  }

  public void setBody(Object body) {
    this.body = body;
  }

  public boolean isIgnoreNullValues() {
    return Boolean.TRUE.equals(ignoreNullValues);
  }

  public void setIgnoreNullValues(Boolean ignoreNullValues) {
    this.ignoreNullValues = ignoreNullValues;
  }

  public boolean isGroupSetCookieHeaders() {
    return Boolean.TRUE.equals(groupSetCookieHeaders);
  }

  public void setGroupSetCookieHeaders(Boolean groupSetCookieHeaders) {
    this.groupSetCookieHeaders = groupSetCookieHeaders;
  }
}
