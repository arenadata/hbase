#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

# Exercise the HBase runtime's Hadoop RPC client against an isolated NameNode.
uri=hdfs://127.0.0.1:8020
hdfs namenode -Dfs.defaultFS="$uri" -format -nonInteractive > /tmp/format.log 2>&1 || {
  cat /tmp/format.log >&2
  exit 1
}
hdfs namenode -Dfs.defaultFS="$uri" > /tmp/namenode.log 2>&1 &
pid=$!
trap 'kill "$pid" 2>/dev/null || true' EXIT
for attempt in {1..60}; do
  if (echo > /dev/tcp/127.0.0.1/8020) 2>/dev/null; then
    HBASE_CLASSPATH="$HADOOP_CONF_DIR" timeout 60 hbase org.apache.hadoop.fs.FsShell -ls "$uri/"
    exit 0
  fi
  kill -0 "$pid" 2>/dev/null || break
  sleep 1
done
cat /tmp/namenode.log >&2
exit 1
