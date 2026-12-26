# MusicBrainz ingestion documentation

- [Extraction architecture](extraction.md) — download, archive, JSONL, enrichment,
  publication, and independent scheduling behavior.
- [Downloader reliability contract](downloader-reliability-contract.md) — timeout, retry,
  cleanup, restart, integrity, and error guarantees compared with Discogs ingestion.
- [State-marker system](state-marker-system.md) — restart, durability, and checksum provenance.
- [Periodic state-marker checkpoints](state-marker-periodic-updates.md) — recovery guarantees.
- [Runtime identity](runtime-identity.md) — repository, image, service, and RabbitMQ names.
- [Publication readiness](publication-readiness.md) — release-history and approval gates.
- [Catalog event contract](../contracts/catalog-events/README.md) — generated artifacts.

The Discogs producer is maintained independently in `groovemap-music/discogs-ingestion`.

## Automation recipes

The `Justfile` follows the GrooveMap capability contract. `setup`, `check`, `format`,
`format-check`, `lint`, `test`, `coverage`, `audit`, `license-check`, `secret-scan`,
`build`, `install-check`, `image`, `bump-preview`, `bump`, and `release-dry-run` retain
their shared meanings. `contract`, `contract-check`, `repository-check`,
`repository-tests`, `build-check`, `cyclonedx`, and `bootstrap` are focused helpers used
by those capabilities. `source-characterization` is the MusicBrainz-specific parser
characterization suite.

The old `publication-history-test` alias was removed because `repository-tests` already
runs the same test module. The old `history-rehearsal` alias was also removed: publication
history was a one-time repository sanitization boundary, not an ongoing build capability.
Its scripts, tests, and [historical readiness record](publication-readiness.md) remain for
auditability. Dependency auditing, local image construction, contract verification, and
release rehearsal remain explicit supported gates. `check` stays credential-free and
does not publish, contact a live service, build an image, or perform a history rewrite.

`hygiene` is a repository extension: the recipe from automation's
[Run publication hygiene locally](https://github.com/groovemap-music/automation/blob/main/docs/interfaces.md#run-publication-hygiene-locally),
plus a pin guard. It runs the publication-hygiene script that CI runs, fetched at the commit
`.github/workflows/ci.yml` pins `reusable-ci.yml` to. `just setup` fetches it (`just hygiene --fetch`)
into the Git directory; `just check` runs it offline over the worktree and every commit not on
`origin/main`. After a pin change, run `just setup` again; until then the recipe exits 2.

## Automation pins

Every `groovemap-music/automation` reference in `.github/workflows/` must read exactly
`uses: .../<file>.yml@<40 lowercase hex> # vX.Y.Z` so Dependabot can move it release by release.
`scripts/verify_automation_pin.py` parses that shape fail-closed (any other line naming the repository,
backslashes, carriage returns, tabs, and quoted, flow, anchored or complex `uses:` syntax are errors) and,
online, checks that the SHA is the commit the `# vX.Y.Z` tag peels to, using
`git ls-remote https://github.com/groovemap-music/automation.git refs/tags/vX.Y.Z refs/tags/vX.Y.Z^{}`.
It never resolves the SHA itself, which would also resolve fork commits. `just hygiene --fetch` runs the
online check before fetching any automation code. `just check` stays offline and checks only the shape.

The CI workflow's caller-owned `Automation pin` job runs the same verifier online on every pin
(`contents: read`, no secrets, `actions/checkout` with `persist-credentials: false`). **Operator action:**
add `Automation pin` to the required status checks in the repository ruleset, next to the reusable CI
checks; this repository cannot change its own settings.
