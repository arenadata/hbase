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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Base64;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.ClusterMetrics;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.BackupInfo;
import org.apache.hadoop.hbase.backup.BackupRequest;
import org.apache.hadoop.hbase.backup.BackupRestoreConstants;
import org.apache.hadoop.hbase.backup.BackupType;
import org.apache.hadoop.hbase.backup.mapreduce.MapReduceBackupMergeJob;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.hbase.thirdparty.com.google.protobuf.ByteString;
import org.apache.hbase.thirdparty.com.google.protobuf.UnknownFieldSet;
import org.apache.hbase.thirdparty.org.apache.commons.cli.CommandLine;
import org.apache.hbase.thirdparty.org.apache.commons.cli.DefaultParser;
import org.apache.hbase.thirdparty.org.apache.commons.cli.Options;

import org.apache.hadoop.hbase.shaded.protobuf.generated.BackupProtos;

@Tag(SmallTests.TAG)
public class TestBackupMetadata {
  @TempDir
  java.nio.file.Path temp;

  // Frozen bytes from the HBase 2.6.3 catalog and BackupManifest writers (10fdc247e56f).
  private static final String LEGACY_FULL_INFO =
    "CgpiYWNrdXBfMTAwEAAaDWZpbGU6L2JhY2t1cHMgASgAOgkKBwoCbnMSAXRAZEhuUABY/////w9g////////////AXAA";
  private static final String LEGACY_INC_INFO =
    "CgpiYWNrdXBfMjAwEAEaDWZpbGU6L2JhY2t1cHMgASgAOgkKBwoCbnMSAXRAyAFI"
      + "0gFQAFj/////D2D///////////8BcAA=";
  private static final String LEGACY_FULL_IMAGE = "CgpiYWNrdXBfMTAwEAAiBwoCbnMSAXQoZDBu";
  private static final String LEGACY_INC_IMAGE =
    "CgpiYWNrdXBfMjAwEAEiBwoCbnMSAXQoyAEw0gE6GwoKYmFja3VwXzEwMBAAIgcKAm5zEgF0KGQwbg==";

  private static UnknownFieldSet futureField() {
    return UnknownFieldSet.newBuilder()
      .addField(100, UnknownFieldSet.Field.newBuilder().addVarint(42).build()).build();
  }

  @Test
  public void rejectsCallerSuppliedSetIdentityLabel() {
    Configuration conf = new Configuration(false);
    conf.setBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, true);
    BackupProtos.BackupMetadata forged = BackupProtos.BackupMetadata.newBuilder()
      .putLabels(BackupRestoreConstants.BACKUP_SET_INSTANCE_ID_LABEL, "user-value").build();
    assertThrows(IOException.class, () -> BackupMetadataWriter.validate(conf, forged));
  }

  @Test
  public void oldNamedBackupRetainsItsOriginalMetadata() throws IOException {
    BackupProtos.BackupMetadata original = BackupProtos.BackupMetadata.newBuilder().setSource("CLI")
      .setBackupSetName("payments").putLabels("team", "finance").build();
    byte[] stored = BackupProtos.BackupInfo.parseFrom(Base64.getDecoder().decode(LEGACY_FULL_INFO))
      .toBuilder().setMetadata(original).build().toByteArray();
    assertEquals(original, BackupInfo.fromByteArray(stored).toProtosBackupInfo().getMetadata());
  }

  @Test
  public void testLegacyCatalogAndPortableManifest() throws Exception {
    String[] infos = { LEGACY_FULL_INFO, LEGACY_INC_INFO };
    String[] images = { LEGACY_FULL_IMAGE, LEGACY_INC_IMAGE };
    for (int i = 0; i < infos.length; i++) {
      BackupInfo catalog = BackupInfo.fromByteArray(Base64.getDecoder().decode(infos[i]));
      java.nio.file.Path copy = Files.createDirectory(temp.resolve(catalog.getBackupId()));
      Files.write(copy.resolve(BackupManifest.MANIFEST_FILE_NAME),
        Base64.getDecoder().decode(images[i]));
      BackupManifest moved = new BackupManifest(new Configuration(), new Path(copy.toString()));
      assertNull(catalog.getMetadata());
      assertNull(moved.toBackupInfo().getMetadata());
      assertEquals(catalog.getBackupId(), moved.toBackupInfo().getBackupId());
      assertEquals(catalog.getType(), moved.toBackupInfo().getType());
      assertEquals(catalog.getTables(), moved.toBackupInfo().getTables());
      assertEquals(i, moved.getBackupImage().getAncestors().size());
    }
  }

  @Test
  public void testDownstreamTagCoexistsWithUpstreamFields() throws Exception {
    assertEquals(1000, BackupProtos.BackupInfo.METADATA_FIELD_NUMBER);
    assertEquals(1000, BackupProtos.BackupImage.METADATA_FIELD_NUMBER);
    BackupProtos.BackupMetadata metadata =
      BackupProtos.BackupMetadata.newBuilder().setSourceClusterId("cluster-1").build();
    // Upstream BackupInfo.total_bytes_copied is field 15.
    UnknownFieldSet catalogFields = UnknownFieldSet.newBuilder()
      .addField(15, UnknownFieldSet.Field.newBuilder().addVarint(4096).build()).build();
    BackupProtos.BackupInfo catalog =
      BackupProtos.BackupInfo.parseFrom(Base64.getDecoder().decode(LEGACY_FULL_INFO)).toBuilder()
        .setUnknownFields(catalogFields).build();
    BackupInfo oldCatalog = BackupInfo.fromByteArray(catalog.toByteArray());
    assertNull(oldCatalog.getMetadata());
    assertEquals(catalogFields, oldCatalog.toProtosBackupInfo().getUnknownFields());
    BackupInfo decoded =
      BackupInfo.fromByteArray(catalog.toBuilder().setMetadata(metadata).build().toByteArray());
    assertEquals(metadata, decoded.getMetadata());
    assertEquals(catalogFields, decoded.toProtosBackupInfo().getUnknownFields());

    UnknownFieldSet manifestFields = UnknownFieldSet.newBuilder().addField(9, UnknownFieldSet.Field
      .newBuilder().addLengthDelimited(ByteString.copyFromUtf8("future")).build()).build();
    BackupProtos.BackupImage image =
      BackupProtos.BackupImage.parseFrom(Base64.getDecoder().decode(LEGACY_FULL_IMAGE)).toBuilder()
        .setUnknownFields(manifestFields).build();
    java.nio.file.Path backup = Files.createDirectory(temp.resolve(image.getBackupId()));
    java.nio.file.Path file = backup.resolve(BackupManifest.MANIFEST_FILE_NAME);
    Path backupPath = new Path(backup.toString());
    Configuration conf = new Configuration();
    Files.write(file, image.toByteArray());
    BackupManifest oldManifest = new BackupManifest(conf, backupPath);
    assertNull(oldManifest.toBackupInfo().getMetadata());
    assertEquals(manifestFields, oldManifest.getBackupImage().toProto().getUnknownFields());
    Files.write(file, image.toBuilder().setMetadata(metadata).build().toByteArray());
    BackupManifest manifest = new BackupManifest(conf, backupPath);
    assertEquals(metadata, manifest.toBackupInfo().getMetadata());
    assertEquals(manifestFields, manifest.getBackupImage().toProto().getUnknownFields());
  }

  @Test
  public void testRetentionAcrossCatalogMutations() throws Exception {
    BackupProtos.BackupMetadata metadata = BackupProtos.BackupMetadata.newBuilder()
      .setBackupSetName("deleted-set").putLabels("owner", "A")
      .putLabels("__example_operation_id", "op-1").setUnknownFields(futureField()).build();
    TableName kept = TableName.valueOf("ns:t");
    TableName removed = TableName.valueOf("ns:u");
    BackupInfo original = new BackupInfo("backup_1", BackupType.FULL,
      new TableName[] { kept, removed }, "file:/backups");
    BackupInfo catalog = BackupInfo.fromProto(original.toProtosBackupInfo().toBuilder()
      .setUnknownFields(futureField()).setMetadata(metadata).build());
    catalog.setDisallowFurtherIncrementals(true); // BackupMasterObserver truncate mutation
    catalog.setTables(Collections.singletonList(kept)); // partial delete
    BackupProtos.BackupInfo encoded = catalog.toProtosBackupInfo();
    assertEquals(futureField(), encoded.getUnknownFields());
    assertEquals(metadata, encoded.getMetadata());
    assertTrue(encoded.getIncrementalBackupDisallowed());
    assertEquals(Collections.singleton(kept), BackupInfo.fromProto(encoded).getTables());
  }

  @Test
  public void testMergeKeepsSurvivorAndDropsRemovedAncestors() throws Exception {
    Configuration conf = new Configuration();
    java.nio.file.Path root = temp;
    BackupProtos.BackupMetadata metadata = BackupProtos.BackupMetadata.newBuilder()
      .setBackupSetName("surviving-set").setDescription("merged backup")
      .putLabels("__example_schedule_name", "nightly").setUnknownFields(futureField()).build();
    BackupProtos.BackupImage image =
      BackupProtos.BackupImage.parseFrom(Base64.getDecoder().decode(LEGACY_INC_IMAGE)).toBuilder()
        .setMetadata(metadata).setUnknownFields(futureField()).build();
    java.nio.file.Path backup = Files.createDirectory(temp.resolve("backup_200"));
    java.nio.file.Path file = backup.resolve(BackupManifest.MANIFEST_FILE_NAME);
    Files.write(file, image.toByteArray());
    class Merge extends MapReduceBackupMergeJob {
      void rewrite() throws IOException {
        updateBackupManifest(root.toUri().toString(), "backup_200",
          Collections.singletonList("backup_100"));
      }
    }
    Merge merge = new Merge();
    merge.setConf(conf);
    merge.rewrite();
    BackupProtos.BackupImage stored = BackupProtos.BackupImage.parseFrom(Files.readAllBytes(file));
    assertEquals(0, stored.getAncestorsCount());
    assertEquals(futureField(), stored.getUnknownFields());
    assertEquals(metadata,
      new BackupManifest(conf, new Path(backup.toString())).toBackupInfo().getMetadata());
  }

  @Test
  public void testCreationMetadataAndAncestors() throws Exception {
    Configuration conf = new Configuration(false);
    Connection conn = mock(Connection.class);
    when(conn.getConfiguration()).thenReturn(conf);
    BackupProtos.BackupMetadata context = BackupProtos.BackupMetadata.newBuilder()
      .setCreatedBy("user").setSource("API").putLabels("__example_operation_id", "operation-1")
      .putLabels("myapp_schedule_id", "schedule-1")
      .putLabels("source_cluster_name", "caller-supplied").build();
    BackupRequest request =
      new BackupRequest.Builder().withMetadata(context).withBackupSetName("original-set").build();
    assertNull(BackupMetadataWriter.capture(conn, request));
    verify(conn, never()).getAdmin();
    BackupMetadataWriter.validate(conf, context.toBuilder().clearLabels().build());
    assertThrows(IOException.class, () -> BackupMetadataWriter.validate(conf,
      context.toBuilder().clearLabels().setDescription("explicit").build()));
    conf.setBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, true);
    conf.set(BackupRestoreConstants.BACKUP_SOURCE_CLUSTER_NAME, " test-cluster ");
    Admin admin = mock(Admin.class);
    when(conn.getAdmin()).thenReturn(admin);
    ClusterMetrics cluster = mock(ClusterMetrics.class);
    when(admin.getClusterMetrics(
      EnumSet.of(ClusterMetrics.Option.CLUSTER_ID, ClusterMetrics.Option.HBASE_VERSION)))
      .thenReturn(cluster).thenThrow(new IOException());
    when(cluster.getClusterId()).thenReturn("cluster-1");
    when(cluster.getHBaseVersion()).thenReturn("server-version");
    BackupProtos.BackupMetadata captured = BackupMetadataWriter.capture(conn, request);
    assertEquals("cluster-1", captured.getSourceClusterId());
    assertEquals("server-version", captured.getHbaseVersion());
    assertEquals("original-set", captured.getBackupSetName());
    assertEquals("operation-1", captured.getLabelsOrThrow("__example_operation_id"));
    assertEquals("schedule-1", captured.getLabelsOrThrow("myapp_schedule_id"));
    assertEquals("test-cluster", captured.getLabelsOrThrow("source_cluster_name"));
    assertTrue(captured.hasBackupClientVersion());
    assertFalse(captured.getBackupClientVersion().contains("${"));
    conf.set(BackupRestoreConstants.BACKUP_SOURCE_CLUSTER_NAME, "   ");
    BackupProtos.BackupMetadata fallback =
      BackupMetadataWriter.capture(conn, new BackupRequest.Builder().withMetadata(context).build());
    assertFalse(fallback.hasSourceClusterId());
    assertFalse(fallback.containsLabels("source_cluster_name"));
    assertEquals("operation-1", fallback.getLabelsOrThrow("__example_operation_id"));
    assertFalse(fallback.hasBackupSetName());
    assertEquals("user", fallback.getCreatedBy());
    BackupInfo ancestor = BackupInfo.fromByteArray(Base64.getDecoder().decode(LEGACY_FULL_INFO));
    ancestor.setMetadata(captured);
    BackupInfo info = BackupInfo.fromByteArray(Base64.getDecoder().decode(LEGACY_INC_INFO));
    info.setMetadata(fallback);
    BackupManifest manifest = new BackupManifest(info);
    manifest.addDependentImage(new BackupManifest(ancestor).getBackupImage());
    assertEquals(fallback, manifest.getBackupImage().toProto().getMetadata());
    assertFalse(manifest.getBackupImage().toProto().getAncestors(0).hasMetadata());
  }

  @Test
  public void testScheduledBackupRetainsUserAndServiceLabels() throws IOException {
    Configuration conf = new Configuration();
    BackupProtos.BackupMetadata.Builder metadata = BackupProtos.BackupMetadata.newBuilder()
      .putLabels("__example_operation_id", "op-1").putLabels("__example_schedule_id", "schedule-1")
      .putLabels("__example_schedule_name", "nightly")
      .putLabels("__example_schedule_run_id", "run-1").putLabels("__example_trigger_type", "CRON");
    for (int i = 0; i < 12; i++) {
      metadata.putLabels("label-" + i, "value-" + i);
    }
    BackupProtos.BackupMetadata requested = metadata.build();
    conf.setBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, false);
    assertThrows(IOException.class, () -> BackupMetadataWriter.validate(conf, requested));
    conf.setBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, true);
    conf.set(BackupRestoreConstants.BACKUP_SOURCE_CLUSTER_NAME, "test-cluster");
    BackupMetadataWriter.validate(conf, requested);
    Connection conn = mock(Connection.class);
    when(conn.getConfiguration()).thenReturn(conf);
    when(conn.getAdmin()).thenThrow(new IOException("Cluster metrics unavailable"));
    BackupProtos.BackupMetadata captured = BackupMetadataWriter.capture(conn,
      new BackupRequest.Builder().withMetadata(requested).build());
    Map<String, String> expected =
      requested.toBuilder().putLabels("source_cluster_name", "test-cluster").getLabelsMap();
    BackupInfo info = BackupInfo.fromByteArray(Base64.getDecoder().decode(LEGACY_FULL_INFO));
    info.setBackupRootDir(temp.toUri().toString());
    info.setMetadata(captured);
    BackupInfo catalog = BackupInfo.fromByteArray(info.toByteArray());
    assertEquals(expected, catalog.getMetadata().getLabelsMap());
    new BackupManifest(info).store(conf);
    Path image = new Path(temp.resolve(info.getBackupId()).toString());
    BackupInfo manifest = new BackupManifest(conf, image).toBackupInfo();
    assertEquals(expected, manifest.getMetadata().getLabelsMap());
  }

  @Test
  public void testRepeatedCliLabelsAndAnnotations() throws Exception {
    Options options = new Options().addOption(null, "label", true, "label").addOption(null,
      "description", true, "description");
    String longKey = StringUtils.repeat('k', 65);
    String longValue = StringUtils.repeat('v', 257);
    CommandLine cli = new DefaultParser().parse(options,
      new String[] { "--label", "team=a=b", "--label", "__example_operation_id=op-1", "--label",
        "myapp_schedule_id=sched-1", "--label", longKey + "=" + longValue, "--description",
        "snapshot" });
    BackupProtos.BackupMetadata metadata = BackupCommands.CreateCommand.readCreateMetadata(cli);
    assertEquals("CLI", metadata.getSource());
    assertNotNull(metadata.getCreatedBy());
    assertEquals("snapshot", metadata.getDescription());
    BackupRequest javaRequest = new BackupRequest.Builder().withMetadata(BackupProtos.BackupMetadata
      .newBuilder().putLabels("team", "a=b").putLabels("__example_operation_id", "op-1")
      .putLabels("myapp_schedule_id", "sched-1").putLabels(longKey, longValue).build()).build();
    Configuration conf = new Configuration(false);
    conf.setBoolean(BackupRestoreConstants.BACKUP_METADATA_WRITE_ENABLED, true);
    BackupMetadataWriter.validate(conf, javaRequest.getMetadata());
    assertEquals(javaRequest.getMetadata().getLabelsMap(), metadata.getLabelsMap());
    BackupInfo catalog = BackupInfo.fromByteArray(Base64.getDecoder().decode(LEGACY_FULL_INFO));
    catalog.setMetadata(javaRequest.getMetadata());
    assertEquals(longValue,
      BackupInfo.fromByteArray(catalog.toByteArray()).getMetadata().getLabelsOrThrow(longKey));
    CommandLine duplicate =
      new DefaultParser().parse(options, new String[] { "--label", "team=A", "--label", "team=B" });
    assertThrows(IOException.class,
      () -> BackupCommands.CreateCommand.readCreateMetadata(duplicate));
    assertThrows(IllegalArgumentException.class,
      () -> BackupRequest.validateAnnotations(null, Collections.singletonMap(" ", "value")));
    assertThrows(IllegalArgumentException.class,
      () -> BackupRequest.validateAnnotations(null, Collections.singletonMap("a=b", "value")));
    assertThrows(IllegalArgumentException.class,
      () -> BackupRequest.validateAnnotations(null, Collections.singletonMap("team", "")));
  }
}
