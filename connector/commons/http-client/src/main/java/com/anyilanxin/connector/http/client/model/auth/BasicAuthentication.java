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
import com.anyilanxin.connector.generator.java.annotation.TemplateProperty.PropertyConstraints;
import com.anyilanxin.connector.generator.java.annotation.TemplateSubType;
import jakarta.validation.constraints.NotEmpty;

@TemplateSubType(id = "basic", label = "Basic")
public record BasicAuthentication(
    @TemplateProperty(
            label = "Username",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true))
        @NotEmpty String username,
    @TemplateProperty(
            label = "Password",
            optional = false,
            feel = FeelMode.optional,
            group = "authentication",
            constraints = @PropertyConstraints(notEmpty = true))
        @NotEmpty String password)
    implements HttpAuthentication {

  public static final String TYPE = "basic";

  @Override
  public String toString() {
    return "BasicAuthentication{" + "username='" + username + "'" + ", password=[REDACTED]" + "}";
  }
}
