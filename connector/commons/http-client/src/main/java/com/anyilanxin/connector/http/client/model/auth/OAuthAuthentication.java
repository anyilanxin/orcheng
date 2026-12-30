/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.anyilanxin.connector.http.client.model.auth;

import com.anyilanxin.connector.generator.java.annotation.FeelMode;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.DropdownPropertyChoice;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.Pattern;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyConstraints;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyType;
import com.anyilanxin.connector.generator.java.annotation.TemplateSubType;
import com.anyilanxin.connector.http.client.authentication.OAuthConstants;
import com.anyilanxin.connector.http.client.hostvalidator.VerifiedHost;
import jakarta.validation.constraints.NotEmpty;
import java.util.HashMap;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;

@TemplateSubType(id = "oauth-client-credentials-flow", label = "OAuth 2.0")
public record OAuthAuthentication(
    @TemplateProperty(
            label = "OAuth 2.0 token endpoint",
            description = "The OAuth token endpoint",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints =
                @PropertyConstraints(
                    notEmpty = true,
                    pattern =
                        @Pattern(
                            value = "^(=|(http://|https://|secrets|\\{\\{).*$)",
                            message = "Must be a http(s) URL")))
        @NotEmpty @VerifiedHost(isUri = true)
        String oauthTokenEndpoint,
    @TemplateProperty(
            label = "Client ID",
            description = "Your application's client ID from the OAuth client",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true))
        @NotEmpty String clientId,
    @TemplateProperty(
            label = "Client secret",
            description = "Your application's client secret from the OAuth client",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true))
        @NotEmpty String clientSecret,
    @TemplateProperty(
            label = "Audience",
            description = "The unique identifier of the target API you want to access",
            optional = true,
            feel = FeelMode.optional,
            group = "authentication")
        String audience,
    @TemplateProperty(
            label = "Client authentication",
            type = PropertyType.Dropdown,
            description =
                "Send client ID and client secret as Basic Auth request in the header, or as client credentials in the request body",
            optional = false,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true),
            choices = {
              @DropdownPropertyChoice(
                  value = "credentialsBody",
                  label = "Send client credentials in body"),
              @DropdownPropertyChoice(
                  value = "basicAuthHeader",
                  label = "Send as Basic Auth header")
            })
        @NotEmpty String clientAuthentication,
    @TemplateProperty(
            label = "Scopes",
            description =
                "The scopes which you want to request authorization for (e.g.read:contacts)",
            optional = true,
            feel = FeelMode.optional,
            group = "authentication")
        String scopes)
    implements HttpAuthentication {

  public static final String TYPE = "oauth-client-credentials-flow";

  public static final String GRANT_TYPE = "client_credentials";

  public Map<String, String> getDataForAuthRequestBody() {
    Map<String, String> data = new HashMap<>();
    data.put(OAuthConstants.GRANT_TYPE, GRANT_TYPE);
    data.put(OAuthConstants.AUDIENCE, this.audience());
    if (StringUtils.isNotBlank(this.scopes())) {
      data.put(OAuthConstants.SCOPE, this.scopes());
    }

    return data;
  }

  @Override
  public String toString() {
    return "OAuthAuthentication{"
        + "oauthTokenEndpoint='"
        + oauthTokenEndpoint
        + "'"
        + ", clientId='"
        + clientId
        + "'"
        + ", clientSecret=[REDACTED]"
        + ", audience='"
        + audience
        + "'"
        + ", clientAuthentication='"
        + clientAuthentication
        + "'"
        + ", scopes='"
        + scopes
        + "'"
        + "}";
  }
}
