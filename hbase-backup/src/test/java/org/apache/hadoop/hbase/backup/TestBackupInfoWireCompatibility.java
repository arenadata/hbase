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
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.Base64;
import java.util.Collections;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import org.apache.hbase.thirdparty.com.google.protobuf.UnknownFieldSet;

import org.apache.hadoop.hbase.shaded.protobuf.generated.BackupProtos;

/**
 * Verifies the catalog format shared by ADH clients during the field 14 transition.
 */
@Tag(SmallTests.TAG)
public class TestBackupInfoWireCompatibility {
  // Frozen with protoc --encode=hbase.pb.BackupInfo using each release's Backup.proto.
  // 2.6.3_arenadata1, 2.6.3_arenadata2 and v2.6.5.3-4.5.0-1 respectively.
  private static final String PRE_FLAG = "CghiYWNrdXBfMRAAGggvYmFja3VwcyABOgkKBwoCbnMSAXQ=";
  private static final String ALLOWED = "CghiYWNrdXBfMRAAGggvYmFja3VwcyABOgkKBwoCbnMSAXRwAA==";
  private static final String BLOCKED = "CghiYWNrdXBfMRAAGggvYmFja3VwcyABOgkKBwoCbnMSAXRwAQ==";

  // Apache HBase 2.6.7, with two WALs, bytes copied, checksum flag and per-table timestamps.
  private static final String APACHE_INCREMENTAL =
    "CghiYWNrdXBfMhABGggvYmFja3VwcyABOgkKBwoCbnMSAXRyBXdhbC0xcgV3YWwt"
      + "MniAIIABAYoBEAoEbnM6dBIICgYKAnJzEHs=";

  @Test
  public void readsLegacyCatalogRows() throws IOException {
    assertFalse(read(PRE_FLAG).isDisallowFurtherIncrementals());
    assertFalse(read(ALLOWED).isDisallowFurtherIncrementals());
    BackupInfo blocked = read(BLOCKED);
    assertTrue(blocked.isDisallowFurtherIncrementals());
    assertEquals(BackupInfo.BackupState.COMPLETE, blocked.getState());
    assertEquals(Collections.singleton(TableName.valueOf("ns:t")), blocked.getTables());
  }

  @Test
  public void readsNewFieldAloneAndHonorsEitherVetoOnConflict() throws IOException {
    assertEquals(1001, BackupProtos.BackupInfo.INCREMENTAL_BACKUP_DISALLOWED_FIELD_NUMBER);
    assertTrue(withNewFlag(PRE_FLAG, true).isDisallowFurtherIncrementals());
    assertFalse(withNewFlag(PRE_FLAG, false).isDisallowFurtherIncrementals());
    assertTrue(withNewFlag(ALLOWED, true).isDisallowFurtherIncrementals());
    assertTrue(withNewFlag(BLOCKED, false).isDisallowFurtherIncrementals());
  }

  @Test
  public void writesBothFlagsForUpgradeAndRollback() throws IOException {
    assertWireFlags(read(PRE_FLAG), false);
    assertWireFlags(read(BLOCKED), true);
    BackupInfo truncated = read(ALLOWED);
    truncated.setDisallowFurtherIncrementals(true);
    assertWireFlags(truncated, true);
    assertWireFlags(withNewFlag(PRE_FLAG, true), true);
    assertWireFlags(withNewFlag(BLOCKED, false), true);
    assertWireFlags(withNewFlag(ALLOWED, true), true);
  }

  @Test
  public void preservesApacheWalFieldsAlongsideAdhFlag() throws IOException {
    BackupInfo info = read(APACHE_INCREMENTAL);
    assertFalse(info.isDisallowFurtherIncrementals());
    info.setDisallowFurtherIncrementals(true);
    BackupInfo rewritten = BackupInfo.fromByteArray(info.toByteArray());
    assertTrue(rewritten.isDisallowFurtherIncrementals());
    assertWireFlags(rewritten, true);
    UnknownFieldSet original =
      UnknownFieldSet.parseFrom(Base64.getDecoder().decode(APACHE_INCREMENTAL));
    UnknownFieldSet actual = UnknownFieldSet.parseFrom(rewritten.toByteArray());
    assertEquals(original.getField(14).getLengthDelimitedList(),
      actual.getField(14).getLengthDelimitedList());
    for (int field = 15; field <= 17; field++) {
      assertEquals(original.getField(field), actual.getField(field));
    }
  }

  private static BackupInfo read(String fixture) throws IOException {
    return BackupInfo.fromByteArray(Base64.getDecoder().decode(fixture));
  }

  private static BackupInfo withNewFlag(String fixture, boolean value) throws IOException {
    BackupProtos.BackupInfo proto =
      BackupProtos.BackupInfo.parseFrom(Base64.getDecoder().decode(fixture));
    byte[] bytes = proto.toBuilder().setIncrementalBackupDisallowed(value).build().toByteArray();
    return BackupInfo.fromByteArray(bytes);
  }

  private static void assertWireFlags(BackupInfo info, boolean expected) throws IOException {
    // Inspect the wire without today's descriptor. Older ADH readers only see varint 14.
    UnknownFieldSet fields = UnknownFieldSet.parseFrom(info.toByteArray());
    long value = expected ? 1L : 0L;
    assertEquals(Collections.singletonList(value), fields.getField(14).getVarintList());
    assertEquals(Collections.singletonList(value), fields.getField(1001).getVarintList());
  }
}
