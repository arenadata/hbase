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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.BackupInfo;
import org.apache.hadoop.hbase.backup.BackupType;
import org.apache.hadoop.hbase.backup.HBackupFileSystem;
import org.apache.hadoop.hbase.backup.impl.BackupManifest;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag(SmallTests.TAG)
public class TestOfflineBackupHistory {
  @TempDir
  public File temp;

  @Test
  public void testOnlyPublishedBackupsAreListed() throws Exception {
    Configuration conf = new Configuration();
    Path root = new Path(temp.toURI());
    Path staging = HBackupFileSystem.getBackupTmpDirPath(root.toString());
    assertTrue(staging.getFileSystem(conf).mkdirs(staging));
    Files.createDirectory(temp.toPath().resolve("backup_300")); // unpublished, with no manifest
    assertTrue(BackupUtils.getHistory(conf, 10, root).isEmpty());

    store(conf, root, "backup_100");
    store(conf, staging, "backup_100"); // duplicate during merge
    store(conf, staging, "backup_200"); // staged only
    List<BackupInfo> history = BackupUtils.getHistory(conf, 10, root);
    assertEquals(1, history.size());
    assertEquals("backup_100", history.get(0).getBackupId());
  }

  private static void store(Configuration conf, Path root, String id) throws Exception {
    BackupInfo info = new BackupInfo(id, BackupType.FULL,
      new TableName[] { TableName.valueOf("ns:t") }, root.toString());
    new BackupManifest(info).store(conf);
  }
}
