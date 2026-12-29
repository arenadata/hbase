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
package org.apache.hadoop.hbase.backup.impl;

import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.backup.BackupRequest;
import org.apache.hadoop.hbase.backup.BackupRestoreConstants;
import org.apache.hadoop.hbase.backup.util.BackupSet;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.hbase.thirdparty.com.google.common.util.concurrent.ThreadFactoryBuilder;

import org.apache.hadoop.hbase.shaded.protobuf.generated.BackupProtos.BackupMetadata;

/** Captures provenance before the first durable catalog write. */
final class BackupMetadataWriter {
  private static final Logger LOG = LoggerFactory.getLogger(BackupMetadataWriter.class);
  private static final String CLIENT_VERSION = readClientVersion();
  // A slow optional master RPC must neither hold up submissions nor accumulate background work.
  private static final ThreadPoolExecutor LOOKUPS = new ThreadPoolExecutor(0, 1, 30,
    TimeUnit.SECONDS, new SynchronousQueue<>(),
    new ThreadFactoryBuilder().setDaemon(true).setNameFormat("backup-cluster-metadata-%d").build());

  private BackupMetadataWriter() {
  }

  private static String readClientVersion() {
    try (InputStream in = BackupMetadataWriter.class.getResourceAsStream("producer.properties")) {
      if (in != null) {
        Properties properties = new Properties();
        properties.load(in);
        return properties.getProperty("version");
      }
    } catch (IOException e) {
      LOG.debug("Backup client version unavailable", e);
    }
    return null;
  }

  static void validate(Configuration conf, BackupMetadata requested) throws IOException {
    if (requested == null) {
      return;
    }
    BackupRequest.validateAnnotations(requested.getDescription(), requested.getLabelsMap());
    if (requested.containsLabels(BackupRestoreConstants.BACKUP_SET_INSTANCE_ID_LABEL)) {
      throw new IOException("The backup set instance ID is assigned by the backup client");
    }
    if (
      (requested.hasDescription() || requested.getLabelsCount() > 0)
        && !conf.getBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, false)
    ) {
      throw new IOException("Backup annotations require "
        + BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED + "=true");
    }
  }

  /**
   * Stamps a matching selection before incremental expansion. An unproven selection keeps its
   * original metadata.
   */
  static BackupMetadata stampSetSelection(Connection conn, BackupRequest request)
    throws IOException {
    BackupMetadata original = request.getMetadata();
    if (
      request.getBackupSetName() == null || request.getTableList() == null
        || request.getTableList().isEmpty()
        || !conn.getConfiguration().getBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED,
          false)
    ) {
      return original;
    }
    try (BackupSystemTable system = new BackupSystemTable(conn)) {
      BackupSet set = system.ensureBackupSetInstance(request.getBackupSetName());
      if (
        set != null && new HashSet<>(request.getTableList()).equals(new HashSet<>(set.getTables()))
      ) {
        BackupMetadata.Builder builder =
          original == null ? BackupMetadata.newBuilder() : original.toBuilder();
        return builder
          .putLabels(BackupRestoreConstants.BACKUP_SET_INSTANCE_ID_LABEL, set.getInstanceId())
          .build();
      }
    } catch (InterruptedIOException interrupted) {
      throw interrupted;
    } catch (IOException unavailable) {
      LOG.warn("Could not record the instance ID for backup set {}", request.getBackupSetName(),
        unavailable);
    }
    return original;
  }

  static BackupMetadata capture(Connection conn, BackupRequest request) throws IOException {
    Configuration conf = conn.getConfiguration();
    if (!conf.getBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, false)) {
      return null;
    }
    BackupMetadata.Builder metadata = request.getMetadata() == null
      ? BackupMetadata.newBuilder()
      : request.getMetadata().toBuilder();
    metadata.clearBackupSetName().clearSourceClusterId().clearHbaseVersion();
    if (request.getBackupSetName() != null) {
      metadata.setBackupSetName(request.getBackupSetName());
    }
    String name = conf.getTrimmed(BackupRestoreConstants.BACKUP_SOURCE_CLUSTER_NAME);
    if (name != null && !name.isEmpty()) {
      metadata.putLabels(BackupRestoreConstants.SOURCE_CLUSTER_NAME_LABEL, name);
    } else {
      metadata.removeLabels(BackupRestoreConstants.SOURCE_CLUSTER_NAME_LABEL);
    }
    metadata.clearBackupClientVersion();
    if (CLIENT_VERSION != null) {
      metadata.setBackupClientVersion(CLIENT_VERSION);
    }
    Future<ClusterMetrics> lookup;
    try {
      lookup = LOOKUPS.submit(() -> {
        try (Admin admin = conn.getAdmin()) {
          return admin.getClusterMetrics(
            EnumSet.of(ClusterMetrics.Option.CLUSTER_ID, ClusterMetrics.Option.HBASE_VERSION));
        }
      });
    } catch (RejectedExecutionException busy) {
      LOG.debug("Skipping cluster provenance lookup while another lookup is active");
      return metadata.build();
    }
    try {
      ClusterMetrics metrics = lookup.get(3, TimeUnit.SECONDS);
      if (metrics.getClusterId() != null) {
        metadata.setSourceClusterId(metrics.getClusterId());
      }
      if (metrics.getHBaseVersion() != null) {
        metadata.setHbaseVersion(metrics.getHBaseVersion());
      }
    } catch (TimeoutException | ExecutionException unavailable) {
      LOG.debug("Cluster provenance unavailable for this backup", unavailable);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw (InterruptedIOException) new InterruptedIOException("Backup submission interrupted")
        .initCause(interrupted);
    } finally {
      lookup.cancel(true);
    }
    return metadata.build();
  }
}
