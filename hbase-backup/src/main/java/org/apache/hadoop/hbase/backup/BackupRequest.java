/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.hadoop.hbase.backup;

import java.util.List;
import java.util.Map;
import org.apache.hadoop.hbase.TableName;
import org.apache.yetus.audience.InterfaceAudience;

import org.apache.hadoop.hbase.shaded.protobuf.generated.BackupProtos.BackupMetadata;

/**
 * POJO class for backup request
 */
@InterfaceAudience.Private
public final class BackupRequest {

  public static class Builder {

    BackupRequest request;

    public Builder() {
      request = new BackupRequest();
    }

    /**
     * Retains client options when expanding the table list or switching to a FULL backup.
     */
    public Builder(BackupRequest source) {
      this();
      request.type = source.type;
      request.tableList = source.tableList;
      request.targetRootDir = source.targetRootDir;
      request.totalTasks = source.totalTasks;
      request.bandwidth = source.bandwidth;
      request.noChecksumVerify = source.noChecksumVerify;
      request.backupSetName = source.backupSetName;
      request.metadata = source.metadata;
      request.yarnPoolName = source.yarnPoolName;
      request.failOnDisallowedIncrementals = source.failOnDisallowedIncrementals;
    }

    /**
     * Reject an invalidated incremental chain instead of taking a FULL backup automatically.
     */
    public Builder withFailOnDisallowedIncrementals(boolean failOnDisallowedIncrementals) {
      request.failOnDisallowedIncrementals = failOnDisallowedIncrementals;
      return this;
    }

    public Builder withBackupType(BackupType type) {
      request.setBackupType(type);
      return this;
    }

    public Builder withTableList(List<TableName> tables) {
      request.setTableList(tables);
      return this;
    }

    public Builder withTargetRootDir(String backupDir) {
      request.setTargetRootDir(backupDir);
      return this;
    }

    public Builder withBackupSetName(String setName) {
      request.setBackupSetName(setName);
      return this;
    }

    public Builder withMetadata(BackupMetadata metadata) {
      request.metadata = metadata;
      return this;
    }

    public Builder withTotalTasks(int numTasks) {
      request.setTotalTasks(numTasks);
      return this;
    }

    public Builder withBandwidthPerTasks(int bandwidth) {
      request.setBandwidth(bandwidth);
      return this;
    }

    public Builder withNoChecksumVerify(boolean noChecksumVerify) {
      request.setNoChecksumVerify(noChecksumVerify);
      return this;
    }

    public Builder withYarnPoolName(String name) {
      request.setYarnPoolName(name);
      return this;
    }

    public BackupRequest build() {
      return request;
    }

  }

  private BackupType type;
  private List<TableName> tableList;
  private String targetRootDir;
  private int totalTasks = -1;
  private long bandwidth = -1L;
  private boolean noChecksumVerify = false;
  private String backupSetName;
  private BackupMetadata metadata;
  private String yarnPoolName;
  private boolean failOnDisallowedIncrementals = false;

  private BackupRequest() {
  }

  public boolean getFailOnDisallowedIncrementals() {
    return failOnDisallowedIncrementals;
  }

  private BackupRequest setBackupType(BackupType type) {
    this.type = type;
    return this;
  }

  public BackupType getBackupType() {
    return this.type;
  }

  private BackupRequest setTableList(List<TableName> tableList) {
    this.tableList = tableList;
    return this;
  }

  public List<TableName> getTableList() {
    return this.tableList;
  }

  private BackupRequest setTargetRootDir(String targetRootDir) {
    this.targetRootDir = targetRootDir;
    return this;
  }

  public String getTargetRootDir() {
    return this.targetRootDir;
  }

  private BackupRequest setTotalTasks(int totalTasks) {
    this.totalTasks = totalTasks;
    return this;
  }

  public int getTotalTasks() {
    return this.totalTasks;
  }

  private BackupRequest setBandwidth(long bandwidth) {
    this.bandwidth = bandwidth;
    return this;
  }

  public long getBandwidth() {
    return this.bandwidth;
  }

  private BackupRequest setNoChecksumVerify(boolean noChecksumVerify) {
    this.noChecksumVerify = noChecksumVerify;
    return this;
  }

  public boolean getNoChecksumVerify() {
    return noChecksumVerify;
  }

  public BackupMetadata getMetadata() {
    return metadata;
  }

  /** Validates backup annotations for native and service clients. */
  public static void validateAnnotations(String description, Map<String, String> labels) {
    if (description != null && description.length() > 1024) {
      throw new IllegalArgumentException("Backup description exceeds 1024 characters");
    }
    if (labels == null) {
      return;
    }
    for (Map.Entry<String, String> label : labels.entrySet()) {
      String key = label.getKey();
      String value = label.getValue();
      if (key == null || key.trim().isEmpty() || key.contains("=")) {
        throw new IllegalArgumentException("Label keys must be nonblank and must not contain '='");
      }
      if (value == null || value.isEmpty()) {
        throw new IllegalArgumentException("Label values must be nonempty");
      }
    }
  }

  public String getBackupSetName() {
    return backupSetName;
  }

  private BackupRequest setBackupSetName(String backupSetName) {
    this.backupSetName = backupSetName;
    return this;
  }

  public String getYarnPoolName() {
    return yarnPoolName;
  }

  public void setYarnPoolName(String yarnPoolName) {
    this.yarnPoolName = yarnPoolName;
  }
}
