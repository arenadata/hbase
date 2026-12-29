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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.backup.BackupInfo;
import org.apache.hadoop.hbase.backup.BackupType;
import org.apache.hadoop.hbase.mapreduce.WALInputFormat;
import org.apache.hadoop.hbase.mapreduce.WALPlayer;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Checks WAL replay boundaries when tables in the same root have different FULL backups.
 */
@Tag(SmallTests.TAG)
public class TestIncrementalBackupManager {
  @Test
  public void testRequireCheckpointsForTheSameServersOnLiveTables() throws IOException {
    TableName a = TableName.valueOf("a");
    TableName b = TableName.valueOf("b");
    Set<TableName> tables = new HashSet<>(Arrays.asList(a, b));
    Map<TableName, Map<String, Long>> checkpoints = new HashMap<>();
    checkpoints.put(a, Collections.singletonMap("rs1", 100L));
    assertThrows(IOException.class,
      () -> IncrementalBackupManager.previousTimestampMins(tables, checkpoints));
    Map<String, Long> later = new HashMap<>();
    checkpoints.put(b, later);
    later.put("rs1", 200L);
    later.put("rs2", 200L);
    assertThrows(IOException.class,
      () -> IncrementalBackupManager.previousTimestampMins(tables, checkpoints));
    later.remove("rs2");
    checkpoints.put(TableName.valueOf("dropped"), Collections.singletonMap("rs2", 1L));
    assertEquals(checkpoints.get(a),
      IncrementalBackupManager.previousTimestampMins(tables, checkpoints));
  }

  @Test
  public void testMissingArchivedWalStopsReplay(@TempDir Path root) {
    TableName table = TableName.valueOf("a");
    String missing = root.resolve("oldWALs/rs1%2C16020%2C1.101").toString();
    IncrementalTableBackupClient client = new IncrementalTableBackupClient() {
      @Override
      protected void walToHFiles(List<String> paths, List<String> tables) throws IOException {
        assertEquals(Collections.singletonList(missing), paths);
        Configuration job = walPlayerConfiguration();
        job.set(FileInputFormat.INPUT_DIR, paths.get(0));
        try (Job context = Job.getInstance(job)) {
          new WALInputFormat().getSplits(context);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          throw new IOException(e);
        }
      }
    };
    client.conf = new Configuration(false);
    client.conf.setBoolean(WALPlayer.IGNORE_MISSING_FILES, true);
    client.backupInfo = new BackupInfo("backup_1", BackupType.INCREMENTAL,
      new TableName[] { table }, root.toString());
    client.backupInfo.setIncrBackupFileList(Collections.singletonList(missing));
    client.backupInfo.setIncrTimestampMap(
      Collections.singletonMap(table, Collections.singletonMap("rs1:16020", 100L)));
    assertThrows(FileNotFoundException.class, client::convertAndCopyWALs);
    assertTrue(client.conf.getBoolean(WALPlayer.IGNORE_MISSING_FILES, false));
  }

  @Test
  public void testReplayExcludesCheckpointAndOlderLogsPerServer() throws IOException {
    String active = "/WALs/rs1,16020,1/rs1%2C16020%2C1.";
    String archived = "/oldWALs/rs2%2C16020%2C2.";
    List<String> logs =
      Arrays.asList(active + 100, active + 101, archived + 150, archived + 200, archived + 201);
    Map<String, Long> cutoff = new HashMap<>();
    cutoff.put("rs1:16020", 100L);
    cutoff.put("rs2:16020", 200L);
    assertEquals(Arrays.asList(active + 101, archived + 201),
      IncrementalBackupManager.logsAfterCheckpoint(logs, cutoff));
  }

  @Test
  public void testNewServerAndArchivedLogsFromUnknownServer() throws IOException {
    String active = "/WALs/new,16020,1/new%2C16020%2C1.99";
    String archive = "/oldWALs/gone%2C16020%2C2.";
    List<String> logs = Arrays.asList(active, archive + 99, archive + 100);
    assertEquals(Arrays.asList(active, archive + 100), IncrementalBackupManager
      .logsAfterCheckpoint(logs, Collections.singletonMap("rs:16020", 100L)));
  }

  @Test
  public void testUnidentifiableServerFailsReplay() {
    assertThrows(IOException.class,
      () -> IncrementalBackupManager.logsAfterCheckpoint(
        Collections.singletonList("/oldWALs/invalid.123"),
        Collections.singletonMap("rs:16020", 100L)));
  }
}
