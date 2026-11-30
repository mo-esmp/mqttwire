# A release is its tag

A change to how MqttWire is released. It amends section 9 ("Decided by the owner") of
[the design](2026-11-19-mqttwire-design.md), the item on publishing: CI's `publish` job pushed
both packages "on a `v*` tag that matches `<Version>`". The design stays the authority for
everything else.

Neither side's code changes: no source file of either package, and nothing in the protocol, the
public API or any limit or deadline.

Status: written on 2026-11-30 with the change itself, at the owner's request; the owner has not
approved the details yet.

## 1. Intent

A release took four steps: a pull request that set `<Version>` in `Directory.Build.props`,
moved the `## Unreleased` entries of `CHANGELOG.md` under a dated version heading and changed
the version in `README.md` and `docs/mqtt-support.md`; its merge; and the tag on the merge
commit. A tag pushed before that pull request built the old version, and the `publish` job
stopped it (`v0.1.0-preview.4` on 2026-11-29). The owner asked that pushing the tag be the
whole release.

## 2. The design

**The version comes from the tag.** `Directory.Build.props` sets `<Version>` to `0.0.0-dev`,
and in a run of GitHub Actions for a tag that starts with `v` to the tag without the `v`. It
reads the tag from `GITHUB_REF_TYPE` and `GITHUB_REF_NAME`, which GitHub sets for every step
and MSBuild reads as properties, so every command of the run gets the version without being
told: the restore, the build, the tests, both packs and the interop's test host. The assemblies
carry it too (`0.1.0-preview.4+<commit>`), and `MqttWire.Server` depends on exactly that
`MqttWire`, as before. A `-p:Version` on the command line overrides it, which the README's
local pack uses.

**The changelog is written ahead of the release.** `## Unreleased` is gone: a change is listed
under the newest heading, which names the next release, and once that release's tag is pushed
the next change starts a new heading above it. A new heading carries no date; the tag and
nuget.org record the day. The headings of the releases before this change keep theirs.

**CI checks the tag against the changelog.** On a `v*` tag, the `dotnet` job's first step
compares the tag with the newest heading of `CHANGELOG.md` and fails if they differ, so a tag
for a version whose changes are listed nowhere, or under another version, publishes nothing.
The `publish` job still checks that both packages carry the tag's version before it pushes.

**Nothing else names the version.** `README.md` packs locally as `99.0.0-local.1`, above every
release, and `docs/mqtt-support.md` says that its copy at a release's tag is that release's
scope.

## 3. What is left to a release

Pushing the tag. `docs/roadmap.md` still records each release, in a pull request of its own when
the owner wants it, as before; nothing in CI depends on it.
