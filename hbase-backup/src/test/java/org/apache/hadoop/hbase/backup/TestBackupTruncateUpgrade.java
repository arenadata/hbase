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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Collections;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.impl.BackupSystemTable;
import org.apache.hadoop.hbase.backup.impl.IncrementalBackupsDisallowedException;
import org.apache.hadoop.hbase.backup.util.BackupUtils;
import org.apache.hadoop.hbase.client.Get;
import org.apache.hadoop.hbase.client.Put;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Table;
import org.apache.hadoop.hbase.testclassification.LargeTests;
import org.apache.hadoop.hbase.util.Bytes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hadoop.hbase.shaded.protobuf.generated.BackupProtos;

/**
 * Verifies that an ADH catalog written before the upgrade still separates the two generations of a
 * truncated table.
 */
@Tag(LargeTests.TAG)
public class TestBackupTruncateUpgrade extends TestBackupBase {

  @Test
  public void testLegacyTruncateRequiresNewFullBackup() throws IOException {
    try (BackupAdmin admin = getBackupAdmin()) {
      // The other table needs a WAL that also contains edits from before TRUNCATE.
      assertTrue(checkSucceeded(fullTableBackup(Collections.singletonList(table4))));
      try (Table other = TEST_UTIL.getConnection().getTable(table4)) {
        putRow(other, "X");
      }
      try (Table table = TEST_UTIL.getConnection().getTable(table3)) {
        putRow(table, "A");
        putRow(table, "B");
      }
      String original = fullTableBackup(Collections.singletonList(table3));
      assertTrue(checkSucceeded(original));

      try (Table table = TEST_UTIL.truncateTable(table3, true)) {
        putRow(table, "C");
        putRow(table, "D");
      }
      assertLegacySessionBlocksIncremental(admin, original);

      String replacement = fullTableBackup(Collections.singletonList(table3));
      assertTrue(checkSucceeded(replacement));
      assertFalse(admin.getBackupInfo(replacement).isDisallowFurtherIncrementals());
      try (Table table = TEST_UTIL.getConnection().getTable(table3)) {
        putRow(table, "E");
      }
      String incremental = admin.backupTables(strictIncremental());
      assertTrue(checkSucceeded(incremental));
      assertEquals(BackupType.INCREMENTAL, admin.getBackupInfo(incremental).getType());

      restoreAndVerify(admin, original, table3, table3_restore, "A", "B");
      restoreAndVerify(admin, incremental, table3, TableName.valueOf("ns3:after_truncate"), "C",
        "D", "E");
      restoreAndVerify(admin, incremental, table4, TableName.valueOf("ns4:other_restore"), "X");
    }
  }

  @SuppressWarnings("deprecation")
  private static void assertLegacySessionBlocksIncremental(BackupAdmin admin, String backupId)
    throws IOException {
    byte[] key = Bytes.toBytes("session:" + backupId);
    byte[] family = Bytes.toBytes("session");
    byte[] qualifier = Bytes.toBytes("context");
    Get get = new Get(key).addColumn(family, qualifier);
    TableName catalogName = BackupSystemTable.getTableName(conf1);
    try (Table catalog = TEST_UTIL.getConnection().getTable(catalogName)) {
      BackupProtos.BackupInfo marked =
        BackupProtos.BackupInfo.parseFrom(catalog.get(get).getValue(family, qualifier));
      assertTrue(marked.getDisallowFurtherIncrementals());
      assertTrue(marked.getIncrementalBackupDisallowed());

      // Reproduce an old master's catalog entry without changing the real snapshot or manifest.
      byte[] legacy = marked.toBuilder().clearIncrementalBackupDisallowed().build().toByteArray();
      catalog.put(new Put(key).addColumn(family, qualifier, legacy));
      long timestamp = catalog.get(get).getColumnLatestCell(family, qualifier).getTimestamp();

      assertTrue(admin.getBackupInfo(backupId).isDisallowFurtherIncrementals());
      assertThrows(IncrementalBackupsDisallowedException.class,
        () -> admin.backupTables(strictIncremental()));

      // Reading the old entry must neither migrate the value nor refresh its TTL.
      Result after = catalog.get(get);
      assertArrayEquals(legacy, after.getValue(family, qualifier));
      assertEquals(timestamp, after.getColumnLatestCell(family, qualifier).getTimestamp());
    }
  }

  private static BackupRequest strictIncremental() {
    return new BackupRequest.Builder().withBackupType(BackupType.INCREMENTAL)
      .withTableList(Collections.singletonList(table3)).withTargetRootDir(BACKUP_ROOT_DIR)
      .withFailOnDisallowedIncrementals(true).build();
  }

  private static void putRow(Table table, String key) throws IOException {
    table.put(new Put(Bytes.toBytes(key)).addColumn(famName, qualName, Bytes.toBytes("v" + key)));
  }

  private static void restoreAndVerify(BackupAdmin admin, String backupId, TableName source,
    TableName target, String... keys) throws IOException {
    admin.restore(BackupUtils.createRestoreRequest(BACKUP_ROOT_DIR, backupId, false,
      new TableName[] { source }, new TableName[] { target }, false));
    try (Table table = TEST_UTIL.getConnection().getTable(target)) {
      assertEquals(keys.length, TEST_UTIL.countRows(table));
      for (String key : keys) {
        Result row = table.get(new Get(Bytes.toBytes(key)));
        assertArrayEquals(Bytes.toBytes("v" + key), row.getValue(famName, qualName), key);
      }
    }
  }
}
