# tempo-oci (tnoff fork of grafana/tempo)

Fork of [grafana/tempo](https://github.com/grafana/tempo) that reads and writes blocks in Oracle Object Storage with
the pod's resource principal, so Tempo needs no `rclone serve s3` gateway sidecar. Tracked in
[tnoff/docker-apps#1945](https://github.com/tnoff/docker-apps/issues/1945). The live Tempo is the `tempo`
component in `tnoff/docker-apps`; this repo builds the image it runs.

## What differs from upstream

- `main` is the release tag we run (`v3.1.2`) plus our commits, not upstream `main`.
- An `oci` trace storage backend (`tempodb/backend/oci`, `storage.trace.backend: oci`) on the OCI Go SDK with
  `provider` (default `resource-principal`, which reads `OCI_RESOURCE_PRINCIPAL_*` from the environment and re-reads
  the token file as it nears expiry, so the pod's `rpst` sidecar can rotate it), `bucket`, `region`, `prefix`, an
  optional `namespace` that skips the namespace lookup, and `part_size`. Large objects and appended blocks are
  multipart uploads, committed on `CloseAppend` and aborted on failure. It is wired into `tempodb`, the usage
  reporter, the backend scheduler and `tempo-cli`. Hedged requests and the user-configurable overrides API are not
  supported.
- `vendor/` carries the OCI SDK.
- `cmd/tempo/Dockerfile.fork` builds the image from source. Upstream's Dockerfile copies a binary built outside the
  image, which the CD here does not do. Its runtime stage is upstream's.

## Image

Pushed to the public `tempo-oci` OCIR repository by `cd.yml` on a push to `main` that changes an image input (or by
a manual run), as `latest` plus an immutable short-sha tag, arm64 only (the cluster is OKE Ampere A1). The cluster
pins the sha through `images/kustomization.yaml` in docker-apps, because its image policy rejects `latest`. The `trigger-bump`
job in `cd.yml` then dispatches `bump-image-pin` to docker-apps, which opens the pin PR (`bump/<source>-<sha>`, source
`tempo-oci`); merge it to deploy. A dispatch that fails does not fail the run, so if no PR appears, bump `newTag` by hand.

## Taking upstream

`.fork-base` holds the upstream release tag `main` is built on, and `main` is that tag plus our commits, so taking
upstream is a rebase of ours. The weekly **upstream watch** (`scheduled.yml`, job `Check upstream`) fails, and so
pings Discord through `notify-failure.yml`, when upstream has a newer patch release in our line (`v3.1.x`) or a
newer release line. Its summary lists the files both sides changed, which is where conflicts will be. Run it by
hand with `gh workflow run scheduled.yml -R tnoff/tempo -f upstream_watch=true`.

```bash
git remote add upstream https://github.com/grafana/tempo.git   # once
git fetch upstream --tags
git checkout -b rebase-v3.1.3 main
git rebase --onto v3.1.3 "$(cat .fork-base)" rebase-v3.1.3
echo v3.1.3 > .fork-base && git commit -am "chore: rebase onto upstream v3.1.3"
```

Then regenerate `vendor/` (`go mod vendor`) and the config reference (`go run pkg/docsgen/generate_manifest.go`),
re-run `go test ./tempodb/backend/oci/`, and open a PR into `main`. Merge it with **rebase or squash**: it is our
commits only, so there is no upstream history to keep. The image builds on the merge.

## CI

`ci.yml` builds `cmd/tempo`, `cmd/tempo-cli`, `tempodb` and `modules/storage`, runs the OCI backend tests and checks
that the generated config reference is current. A PR that changes only prose (root `*.md`, `docs/`, `fork-techdocs/`,
`catalog-info.yaml`, `renovate.json`, `CODEOWNERS`, `.fork-base`) skips the build; the secret scan always runs.
`CI result` is the one required check. Upstream's own workflows are removed.

## Ownership

`.github/CODEOWNERS` is `* @tnoff`. Upstream's own `CODEOWNERS` at the repo root names Grafana teams, which do not
exist here; GitHub reads `.github/CODEOWNERS` first, so the upstream file is left alone and a rebase does not
conflict on it.

## Renovate

`renovate.json` manages only the workflow pins. Go modules and `vendor/` are not managed: bumping them here would
make the fork something upstream never released. Nothing automerges. Upstream's `renovate.json5` is removed.
