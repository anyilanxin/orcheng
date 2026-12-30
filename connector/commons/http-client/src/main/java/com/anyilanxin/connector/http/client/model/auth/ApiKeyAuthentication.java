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
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyConstraints;
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyType;
import com.anyilanxin.connector.generator.java.annotation.TemplateSubType;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

@TemplateSubType(id = "apiKey", label = "API key")
public record ApiKeyAuthentication(
    @TemplateProperty(
            label = "Api key location",
            type = PropertyType.Dropdown,
            optional = false,
            defaultValue = "headers",
            group = "authentication",
            description = "Choose type: Send API key in header or as query parameter.",
            constraints = @PropertyConstraints(notEmpty = true),
            choices = {
              @DropdownPropertyChoice(value = "headers", label = "Headers"),
              @DropdownPropertyChoice(value = "query", label = "Query parameters")
            })
        @NotNull ApiKeyLocation apiKeyLocation,
    @TemplateProperty(
            label = "API key name",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true))
        @NotEmpty String name,
    @TemplateProperty(
            label = "API key value",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true))
        @NotEmpty String value)
    implements HttpAuthentication {

  public static final String TYPE = "apiKey";

  public boolean isQueryLocationApiKeyAuthentication() {
    return ApiKeyLocation.QUERY == apiKeyLocation;
  }

  @Override
  public String toString() {
    return "ApiKeyAuthentication{"
        + "apiKeyLocation="
        + apiKeyLocation
        + ", name='"
        + name
        + "'"
        + ", value=[REDACTED]"
        + "}";
  }
}
