# HBase runtime image

Run **HBase image** from the Actions tab. The workflow must be present on
the default branch. It runs manually, independently of CI and Maven releases.

| Input | Effect |
| --- | --- |
| `hbase_ref` | Optional branch, tag or commit in this repository. Defaults to the workflow commit. |
| `publish` | Off by default. Enable to push the tested image to GHCR. |

The workflow builds the HBase server distribution from the selected revision
using JDK 17 and the Hadoop 3 Maven profile. The Linux amd64 image includes
JRE 17 and Hadoop 3.3.6. It runs `/opt/hbase/bin/hbase` as the `hadoop` user
and defaults to `version`. Supply HBase commands as container arguments and
mount custom configuration at `/opt/hbase/conf` as needed.

Before saving the image, the workflow checks the HBase version and uses the
HBase classpath to list the root of a temporary HDFS instance. The NameNode
runs in the same container with external networking disabled.

## Run locally

Download and extract the `hbase-image` workflow artifact within three days.
Set `HBASE_IMAGE` to the tagged image name from the build summary, then run

```sh
docker load -i hbase-image.tar.gz
docker run --rm --platform linux/amd64 "$HBASE_IMAGE" version
```

## Publish

The optional publish job loads the same archive and uses its own
`GITHUB_TOKEN` with `packages: write`. The image name is
`ghcr.io/arenadata/hbase:arenadata-<hbase-version>-hadoop3.3.6-<sha12>`,
where `<sha12>` is the first 12 characters of the selected HBase commit.
Use the digest from the publish summary to pin the exact image.
