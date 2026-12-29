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

ARG HADOOP_VERSION=3.3.6
FROM eclipse-temurin:17-jre AS java
FROM apache/hadoop:${HADOOP_VERSION}

ARG HBASE_VERSION
USER root
# The Hadoop base ships Java 8. The ADH RPC client needs a newer ByteBuffer API.
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ADD --chown=hadoop:root hbase-bin.tar.gz /opt/
RUN test -x "/opt/hbase-${HBASE_VERSION}/bin/hbase" \
    && mkdir -p "/opt/hbase-${HBASE_VERSION}/logs" \
    && chown hadoop:root "/opt/hbase-${HBASE_VERSION}/logs" \
    && ln -s "/opt/hbase-${HBASE_VERSION}" /opt/hbase

ENV JAVA_HOME=/opt/java/openjdk \
    HBASE_HOME=/opt/hbase \
    HBASE_CONF_DIR=/opt/hbase/conf \
    HADOOP_HOME=/opt/hadoop \
    HADOOP_CONF_DIR=/opt/hadoop/etc/hadoop \
    PATH=/opt/java/openjdk/bin:/opt/hbase/bin:${PATH}

USER hadoop
ENTRYPOINT ["/opt/hbase/bin/hbase"]
CMD ["version"]
