# KV Agent binary releases

Start from a reviewed commit containing `.github/workflows/kv-agent-release.yml`.
The fork maintains this workflow on `release/kv-agent`. GitHub uses the
tagged commit's workflow and Agent source. A branch push alone never releases
these libraries. No change to the default branch is required.

Check the exact committed source before choosing **one** tag per version:

```sh
git log -1 --oneline
git push origin HEAD:refs/tags/kv-agent-v1.0.0
```

The command above builds Linux amd64 only. For amd64 and arm64 together, use
`git push origin HEAD:refs/tags/kv-agent-all-v1.0.0` instead. Replace the
example version with a new numeric `MAJOR.MINOR.PATCH`. Do not move a tag.
Use `kv-agent-check-<unique-lowercase-id>` to rehearse both builds with
Actions artifacts only. Choose a fresh tag for each rehearsal.

Both release tags above produce the title `kv-agent-v1.0.0` and the archive
`kv-agent-v1.0.0-linux-amd64.tar.gz`. The `all` tag also builds
`kv-agent-v1.0.0-linux-arm64.tar.gz`. Each checksum filename appends
`.sha256` to the archive name. The release stays attached to the original tag.

Each native job builds against a pinned Ceph 20.2.5 SDK, runs the MON smoke
test when present, and loads the packaged Agent with its adjacent Ceph library.
The tarball contains `libkv_agent.so` and `libceph-common.so.2`. Extract both
into the same directory. Target systems need compatible system libraries.
Check the download with `sha256sum -c <archive>.sha256`.

Find the workflow under Actions. Artifacts are retained for seven days.
For release tags, all requested architectures must pass before the workflow
creates a draft under Releases. Review the attached archives and checksums,
then click **Publish release** to make the release public. The Git tag itself
is visible immediately. Deleting a draft does not remove the tag.
