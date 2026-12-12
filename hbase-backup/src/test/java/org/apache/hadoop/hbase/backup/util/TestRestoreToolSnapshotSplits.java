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
package org.apache.hadoop.hbase.backup.util;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.BackupRestoreFactory;
import org.apache.hadoop.hbase.backup.HBackupFileSystem;
import org.apache.hadoop.hbase.backup.RestoreJob;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.client.ColumnFamilyDescriptorBuilder;
import org.apache.hadoop.hbase.client.Connection;
import org.apache.hadoop.hbase.client.RegionInfo;
import org.apache.hadoop.hbase.client.RegionInfoBuilder;
import org.apache.hadoop.hbase.client.TableDescriptor;
import org.apache.hadoop.hbase.client.TableDescriptorBuilder;
import org.apache.hadoop.hbase.snapshot.SnapshotDescriptionUtils;
import org.apache.hadoop.hbase.snapshot.SnapshotManifest;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;

import org.apache.hadoop.hbase.shaded.protobuf.ProtobufUtil;
import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDataManifest;
import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotDescription;
import org.apache.hadoop.hbase.shaded.protobuf.generated.SnapshotProtos.SnapshotRegionManifest;

@Tag(SmallTests.TAG)
public class TestRestoreToolSnapshotSplits {
  @TempDir
  public File temporaryFolder;

  private static final TableName SOURCE = TableName.valueOf("source");
  private static final TableName TARGET = TableName.valueOf("restored");
  private static final String BACKUP_ID = "backup_1";

  @Test
  public void testOriginalSplitComesFromManifestRatherThanFirstHFileRow() throws Exception {
    RestoreTool tool = toolWithSnapshot("", "m");
    stubArchive(tool);
    Admin admin = mockAdmin(false);

    restore(tool, admin, false, true);

    assertCreatedSplits(admin, "m");
    verify(tool, never()).generateBoundaryKeys(any());
  }

  @Test
  public void testEmptyRegionsRetainTheirSnapshotBoundariesWithoutAnArchive() throws Exception {
    RestoreTool tool = toolWithSnapshot("", "g", "m", "t");
    Admin admin = mockAdmin(false);

    restore(tool, admin, false, true);

    assertCreatedSplits(admin, "g", "m", "t");
    verify(tool, never()).generateBoundaryKeys(any());
  }

  @Test
  public void testDisabledOriginalSplitsStillUsesHFileBoundaries() throws Exception {
    RestoreTool tool = toolWithSnapshot("", "m");
    stubArchive(tool);
    Admin admin = mockAdmin(false);

    restore(tool, admin, false, false);

    assertCreatedSplits(admin, "n_change2");
    verify(tool, never()).getSnapshotBoundaryKeys(any());
  }

  @Test
  public void testOverwritePreservesExistingTargetSplits() throws Exception {
    RestoreTool tool = toolWithSnapshot("", "m");
    Admin admin = mockAdmin(true);

    restore(tool, admin, true, true);

    verify(admin).disableTable(TARGET);
    verify(admin).truncateTable(TARGET, true);
    verify(admin, never()).createTable(any(TableDescriptor.class));
    verify(admin, never()).createTable(any(TableDescriptor.class), any(byte[][].class));
    verify(tool, never()).getSnapshotBoundaryKeys(any());
  }

  private RestoreTool toolWithSnapshot(String... starts) throws IOException {
    Configuration conf = new Configuration();
    conf.setClass(BackupRestoreFactory.HBASE_INCR_RESTORE_IMPL_CLASS, NoOpRestoreJob.class,
      RestoreJob.class);
    Path backupRoot = new Path(temporaryFolder.toURI());
    RestoreTool tool =
      spy(new RestoreTool(conf, backupRoot, new Path(backupRoot, "restore"), BACKUP_ID));
    Path snapshotDir =
      new Path(tool.getTableSnapshotPath(backupRoot, SOURCE, BACKUP_ID), "snapshot");
    FileSystem fs = backupRoot.getFileSystem(conf);
    fs.mkdirs(snapshotDir);
    SnapshotDescription description = SnapshotDescription.newBuilder().setName("snapshot")
      .setTable(SOURCE.getNameAsString()).setVersion(2).build();
    SnapshotDescriptionUtils.writeSnapshotInfo(description, snapshotDir, fs);
    TableDescriptor descriptor = TableDescriptorBuilder.newBuilder(SOURCE)
      .setColumnFamily(ColumnFamilyDescriptorBuilder.of("cf")).build();
    SnapshotDataManifest.Builder manifest =
      SnapshotDataManifest.newBuilder().setTableSchema(ProtobufUtil.toTableSchema(descriptor));
    for (int i = starts.length - 1; i >= 0; i--) {
      RegionInfo region = RegionInfoBuilder.newBuilder(SOURCE).setStartKey(Bytes.toBytes(starts[i]))
        .setEndKey(i + 1 < starts.length ? Bytes.toBytes(starts[i + 1]) : new byte[0])
        .setRegionId(i + 1).build();
      // No family files: even wholly empty regions must contribute their actual split keys.
      manifest.addRegionManifests(SnapshotRegionManifest.newBuilder()
        .setRegionInfo(ProtobufUtil.toRegionInfo(region)).build());
    }
    try (FSDataOutputStream out =
      fs.create(new Path(snapshotDir, SnapshotManifest.DATA_MANIFEST_NAME))) {
      manifest.build().writeTo(out);
    }
    return tool;
  }

  private void stubArchive(RestoreTool tool) throws IOException {
    Path archive = new Path(tool.backupRootPath, "archive");
    ArrayList<Path> regions =
      new ArrayList<>(Arrays.asList(new Path(archive, "lower"), new Path(archive, "upper")));
    doReturn(archive).when(tool).getTableArchivePath(SOURCE);
    doReturn(regions).when(tool).getRegionList(SOURCE);
    doReturn(new byte[][] { Bytes.toBytes("n_change2") }).when(tool).generateBoundaryKeys(any());
  }

  private Admin mockAdmin(boolean exists) throws IOException {
    Admin admin = mock(Admin.class);
    when(admin.tableExists(TARGET)).thenReturn(exists);
    when(admin.isTableAvailable(TARGET)).thenReturn(true);
    return admin;
  }

  private void restore(RestoreTool tool, Admin admin, boolean overwrite, boolean keepSplits)
    throws IOException {
    Connection connection = mock(Connection.class);
    when(connection.getAdmin()).thenReturn(admin);
    Path tablePath = HBackupFileSystem.getTableBackupPath(SOURCE, tool.backupRootPath, BACKUP_ID);
    tool.fullRestoreTable(connection, tablePath, SOURCE, TARGET, overwrite, keepSplits, null);
  }

  private void assertCreatedSplits(Admin admin, String... expected) throws IOException {
    ArgumentCaptor<byte[][]> keys = ArgumentCaptor.forClass(byte[][].class);
    ArgumentCaptor<TableDescriptor> descriptor = ArgumentCaptor.forClass(TableDescriptor.class);
    verify(admin).createTable(descriptor.capture(), keys.capture());
    assertEquals(TARGET, descriptor.getValue().getTableName());
    assertEquals(expected.length, keys.getValue().length);
    for (int i = 0; i < expected.length; i++) {
      assertArrayEquals(Bytes.toBytes(expected[i]), keys.getValue()[i]);
    }
  }

  public static class NoOpRestoreJob implements RestoreJob {
    private Configuration conf;

    @Override
    public void run(Path[] dirPaths, TableName[] fromTables, Path restoreRootDir,
      TableName[] toTables, boolean fullBackupRestore) {
      // The unit tests verify target creation, not MapReduce execution.
    }

    @Override
    public Configuration getConf() {
      return conf;
    }

    @Override
    public void setConf(Configuration configuration) {
      conf = configuration;
    }
  }
}
