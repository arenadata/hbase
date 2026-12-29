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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.impl.IncrementalBackupsDisallowedException;
import org.apache.hadoop.hbase.client.Admin;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

@Tag(LargeTests.TAG)
public class TestDisallowIncrementalBackups extends TestBackupBase {

  static {
    provider = "multiwal";
  }

  @Test
  public void testExpandedRequestChecksEachBaseAndFallsBackToRealFull() throws IOException {
    List<TableName> tables = Arrays.asList(table1, table2);
    try (BackupAdmin client = getBackupAdmin();
      Admin admin = TEST_UTIL.getConnection().getAdmin()) {
      String original = client.backupTables(
        createBackupRequest(BackupType.FULL, Collections.singletonList(table1), BACKUP_ROOT_DIR));
      admin.disableTable(table1);
      admin.truncateTable(table1, true);
      assertTrue(client.getBackupInfo(original).isDisallowFurtherIncrementals());

      // This is the latest FULL in the root, but it does not cover the truncated table.
      List<TableName> selected = Collections.singletonList(table2);
      String other =
        client.backupTables(createBackupRequest(BackupType.FULL, selected, BACKUP_ROOT_DIR));
      assertFalse(client.getBackupInfo(other).isDisallowFurtherIncrementals());
      BackupRequest request =
        createBackupRequest(BackupType.INCREMENTAL, selected, BACKUP_ROOT_DIR);
      BackupRequest strict =
        new BackupRequest.Builder(request).withFailOnDisallowedIncrementals(true).build();
      assertThrows(IncrementalBackupsDisallowedException.class, () -> client.backupTables(strict));
      assertEquals(selected, strict.getTableList());

      String replacement = client.backupTables(request);
      BackupInfo info = client.getBackupInfo(replacement);
      assertEquals(BackupInfo.BackupState.COMPLETE, info.getState());
      assertEquals(BackupType.FULL, info.getType());
      assertEquals(new HashSet<>(tables), info.getTables());
      assertEquals(BackupType.FULL,
        HBackupFileSystem.getManifest(conf1, new Path(BACKUP_ROOT_DIR), replacement).getType());
      assertEquals(BackupType.INCREMENTAL, request.getBackupType());
      String incremental = client.backupTables(strict);
      assertEquals(BackupType.INCREMENTAL, client.getBackupInfo(incremental).getType());
    }
  }
}
