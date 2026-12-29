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
package org.apache.hadoop.hbase.backup.mapreduce;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hbase.TableName;
import org.apache.hadoop.hbase.testclassification.SmallTests;
import org.apache.hadoop.hbase.tool.BulkLoadHFiles;
import org.apache.hadoop.hbase.util.EnvironmentEdgeManager;
import org.apache.hadoop.hbase.util.ManualEnvironmentEdge;
import org.apache.hadoop.util.Tool;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

@Tag(SmallTests.TAG)
public class TestMapReduceRestoreToOriginalSplitsJob {
  @TempDir
  public File temporary;

  private final TableName source = TableName.valueOf("source");
  private final TableName target = TableName.valueOf("target");
  private Configuration conf;
  private FileSystem fs;
  private Path root;
  private Tool copyJob;
  private BulkLoadHFiles loader;
  private MapReduceRestoreToOriginalSplitsJob restoreJob;

  @BeforeEach
  public void setUp() throws Exception {
    conf = new Configuration(false);
    conf.set("fs.defaultFS", "file:///");
    conf.set("fs.file.impl", "org.apache.hadoop.fs.RawLocalFileSystem");
    conf.setBoolean("fs.file.impl.disable.cache", true);
    root = new Path(temporary.toURI());
    fs = root.getFileSystem(conf);
    copyJob = mock(Tool.class);
    loader = mock(BulkLoadHFiles.class);
    restoreJob = new MapReduceRestoreToOriginalSplitsJob() {
      @Override
      Tool getDistCp(Configuration configuration, boolean fullBackupRestore) {
        assertTrue(fullBackupRestore);
        return copyJob;
      }

      @Override
      BulkLoadHFiles createLoader(Configuration configuration) {
        assertTrue(configuration.getBoolean(BulkLoadHFiles.ALWAYS_COPY_FILES, false));
        return loader;
      }
    };
    restoreJob.setConf(conf);
    ManualEnvironmentEdge edge = new ManualEnvironmentEdge();
    edge.setValue(1);
    EnvironmentEdgeManager.injectEdge(edge);
  }

  @AfterEach
  public void tearDown() throws Exception {
    EnvironmentEdgeManager.reset();
    if (fs != null) {
      fs.close();
    }
  }

  @Test
  public void testEachRegionLoadsFromItsOwnFreshFamilyDirectory() throws Exception {
    Path lower = region("lower", "a_keep,d_col");
    Path upper = region("upper", "n_change2,z_keep");
    List<Path> destinations = new ArrayList<>();
    List<String> loaded = new ArrayList<>();
    when(copyJob.run(any(String[].class))).thenAnswer(invocation -> {
      String[] args = invocation.getArgument(0);
      Path destination = new Path(args[1]);
      assertFalse(fs.exists(destination), "Copy must never reuse an existing region destination");
      destinations.add(destination);
      assertTrue(FileUtil.copy(fs, new Path(args[0]), fs, destination, false, conf));
      return 0;
    });
    when(loader.bulkLoad(eq(target), any(Path.class))).thenAnswer(invocation -> {
      Path destination = invocation.getArgument(1);
      FileStatus[] families = fs.listStatus(destination);
      assertEquals(1, families.length);
      assertEquals("cf", families[0].getPath().getName());
      for (FileStatus file : fs.listStatus(families[0].getPath())) {
        assertTrue(file.isFile(), "Bulk loader must see HFiles, not nested region directories");
        try (FSDataInputStream in = fs.open(file.getPath())) {
          loaded.add(in.readUTF());
        }
      }
      // Copy mode deliberately leaves the first region in staging, as the real loader does.
      return Collections.emptyMap();
    });

    restoreJob.run(new Path[] { lower, upper }, new TableName[] { source },
      new Path(root, "output"), new TableName[] { target }, true);

    assertEquals(Arrays.asList("a_keep,d_col", "n_change2,z_keep"), loaded);
    assertEquals(2, destinations.size());
    assertNotEquals(destinations.get(0), destinations.get(1));
  }

  @Test
  public void testNestedRegionDirectoryFailsBeforeBulkLoad() throws Exception {
    Path sourceRegion = region("source-region", "a_keep");
    when(copyJob.run(any(String[].class))).thenAnswer(invocation -> {
      String[] args = invocation.getArgument(0);
      fs.mkdirs(new Path(new Path(args[1]), "unexpected-region/cf"));
      return 0;
    });

    IOException error =
      assertThrows(IOException.class, () -> restoreJob.run(new Path[] { sourceRegion },
        new TableName[] { source }, new Path(root, "output"), new TableName[] { target }, true));

    assertTrue(error.getMessage().contains("Unexpected nested directory"));
    verifyNoInteractions(loader);
  }

  private Path region(String name, String rows) throws IOException {
    Path path = new Path(root, "backup/" + name);
    try (FSDataOutputStream out = fs.create(new Path(path, "cf/hfile"))) {
      out.writeUTF(rows);
    }
    return path;
  }
}
