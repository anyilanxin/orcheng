/*
 * Copyright © 2026 Xuanhong Zhou (Anyilanxin, anyilanxin@aliyun.com)
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */
package com.anyilanxin.orcheng.protocol.business.impl.record.commandapi.deployment.create;

import static com.anyilanxin.orcheng.protocol.business.impl.BusinessRecordConstant.*;
import static com.anyilanxin.orcheng.structpack.util.BufferUtil.*;

import com.anyilanxin.orcheng.protocol.business.record.commandapi.record.deployment.create.DeploymentTemplateDefinitionResponseRecordValue;
import com.anyilanxin.orcheng.protocol.common.UnifiedRecordValue;
import com.anyilanxin.orcheng.structpack.AutoDeclareProperties;
import com.anyilanxin.orcheng.structpack.property.BinaryProperty;
import com.anyilanxin.orcheng.structpack.property.IntegerProperty;
import com.anyilanxin.orcheng.structpack.property.LongProperty;
import com.anyilanxin.orcheng.structpack.property.StringProperty;
import com.anyilanxin.orcheng.structpack.util.BufferUtil;
import com.fasterxml.jackson.annotation.JsonIgnore;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * 部署返回的模板定义信息 Record。
 *
 * @author zxuanhong
 * @since 2026.12.1
 */
@AutoDeclareProperties
public class DeploymentTemplateDefinitionResponseRecord
    extends UnifiedRecordValue<DeploymentTemplateDefinitionResponseRecord>
    implements DeploymentTemplateDefinitionResponseRecordValue {
  private final LongProperty templateDefinitionIdProp =
      new LongProperty(1, "TEMPLATE_DEFINITION_ID", -1);
  private final StringProperty templateDefinitionKeyProp =
      new StringProperty(2, "TEMPLATE_DEFINITION_KEY", "");
  private final StringProperty templateDefinitionNameProp =
      new StringProperty(3, "TEMPLATE_DEFINITION_NAME", "");
  private final IntegerProperty templateDefinitionVersionProp =
      new IntegerProperty(4, "TEMPLATE_DEFINITION_VERSION", 0);
  private final StringProperty versionTagProp = new StringProperty(5, VERSION_TAG, "");
  private final LongProperty resourceDefinitionIdProp =
      new LongProperty(6, "RESOURCE_DEFINITION_ID", -1);
  private final StringProperty resourceDefinitionNameProp =
      new StringProperty(7, "RESOURCE_DEFINITION_NAME", "");
  private final BinaryProperty checksumProp = new BinaryProperty(8, "CHECKSUM", new UnsafeBuffer());

  public DeploymentTemplateDefinitionResponseRecord() {
    super(8);
    declareProperty(templateDefinitionIdProp)
        .declareProperty(templateDefinitionKeyProp)
        .declareProperty(templateDefinitionNameProp)
        .declareProperty(templateDefinitionVersionProp)
        .declareProperty(versionTagProp)
        .declareProperty(resourceDefinitionIdProp)
        .declareProperty(resourceDefinitionNameProp)
        .declareProperty(checksumProp);
  }

  @Override
  public long getTemplateDefinitionId() {
    return templateDefinitionIdProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setTemplateDefinitionId(
      final long templateDefinitionId) {
    templateDefinitionIdProp.setValue(templateDefinitionId);
    return this;
  }

  @Override
  public String getTemplateDefinitionKey() {
    return bufferAsString(templateDefinitionKeyProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTemplateDefinitionKeyBuffer() {
    return templateDefinitionKeyProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setTemplateDefinitionKey(
      final String templateDefinitionKey) {
    if (templateDefinitionKey != null) {
      templateDefinitionKeyProp.setValue(wrapString(templateDefinitionKey));
    }
    return this;
  }

  public DeploymentTemplateDefinitionResponseRecord setTemplateDefinitionKey(
      final DirectBuffer templateDefinitionKey) {
    templateDefinitionKeyProp.setValue(templateDefinitionKey);
    return this;
  }

  @Override
  public String getTemplateDefinitionName() {
    return bufferAsString(templateDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getTemplateDefinitionNameBuffer() {
    return templateDefinitionNameProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setTemplateDefinitionName(
      final String templateDefinitionName) {
    if (templateDefinitionName != null) {
      templateDefinitionNameProp.setValue(wrapString(templateDefinitionName));
    }
    return this;
  }

  public DeploymentTemplateDefinitionResponseRecord setTemplateDefinitionName(
      final DirectBuffer templateDefinitionName) {
    templateDefinitionNameProp.setValue(templateDefinitionName);
    return this;
  }

  @Override
  public int getTemplateDefinitionVersion() {
    return templateDefinitionVersionProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setTemplateDefinitionVersion(
      final int templateDefinitionVersion) {
    templateDefinitionVersionProp.setValue(templateDefinitionVersion);
    return this;
  }

  @Override
  public String getVersionTag() {
    return bufferAsString(versionTagProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getVersionTagBuffer() {
    return versionTagProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setVersionTag(final String versionTag) {
    if (versionTag != null) {
      versionTagProp.setValue(wrapString(versionTag));
    }
    return this;
  }

  public DeploymentTemplateDefinitionResponseRecord setVersionTag(final DirectBuffer versionTag) {
    versionTagProp.setValue(versionTag);
    return this;
  }

  @Override
  public long getResourceDefinitionId() {
    return resourceDefinitionIdProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setResourceDefinitionId(
      final long resourceDefinitionId) {
    resourceDefinitionIdProp.setValue(resourceDefinitionId);
    return this;
  }

  @Override
  public String getResourceDefinitionName() {
    return bufferAsString(resourceDefinitionNameProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getResourceDefinitionNameBuffer() {
    return resourceDefinitionNameProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setResourceDefinitionName(
      final String resourceName) {
    if (resourceName != null) {
      resourceDefinitionNameProp.setValue(wrapString(resourceName));
    }
    return this;
  }

  public DeploymentTemplateDefinitionResponseRecord setResourceDefinitionName(
      final DirectBuffer resourceName) {
    resourceDefinitionNameProp.setValue(resourceName);
    return this;
  }

  @Override
  public byte[] getChecksum() {
    return bufferAsArray(checksumProp.getValue());
  }

  @JsonIgnore
  public DirectBuffer getChecksumBuffer() {
    return checksumProp.getValue();
  }

  public DeploymentTemplateDefinitionResponseRecord setChecksum(
      final DirectBuffer checksum, final int offset, final int length) {
    checksumProp.setValue(checksum, offset, length);
    return this;
  }

  public DeploymentTemplateDefinitionResponseRecord setChecksum(final byte[] checksum) {
    checksumProp.setValue(BufferUtil.wrapArray(checksum));
    return this;
  }

  @Override
  protected DeploymentTemplateDefinitionResponseRecord newRecord() {
    return new DeploymentTemplateDefinitionResponseRecord();
  }
}
