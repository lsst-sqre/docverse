# Docverse

Docverse is a hosting platform for versioned documentation websites, built by [Rubin Observatory](https://www.lsst.io).

The design is documented in [SQR-112: Docverse documentation hosting platform design](https://sqr-112.lsst.io).

## Development setup

Docverse uses [uv](https://docs.astral.sh/uv/) for dependency management.

```bash
make init    # Install dependencies and set up pre-commit hooks
make test    # Run tests
make lint    # Run linters
make typing  # Run type checking
make run     # Start the development server on port 8080
```

## Updating dependencies

The Python dependencies of the server and the client are pinned in
`uv.lock`. The lint hooks are listed in `.pre-commit-config.yaml` and run
by [prek](https://github.com/j178/prek). Each hook repository is pinned to
a commit, with the tag of that commit in a comment:

```yaml
rev: 3e8a8703264a2f4a69428a0aa4dcb512790b2c8c  # frozen: v6.0.0
```

A pinned hook still installs its tool from PyPI. The pin protects against
a moved tag in the hook repository only.

### make update-deps

```bash
make update-deps  # Update uv.lock, the hooks and the uv image
make update       # The same, followed by "make init"
```

`make update-deps` takes the newest release that is at least seven days
old:

- It updates every package in `uv.lock`.
- It updates every hook with `prek autoupdate --freeze --cooldown-days 7`.
  `--freeze` keeps the commit-and-comment form. The target also passes the
  tag patterns in `PREK_EXCLUDE_TAGS` in the `Makefile` as `--exclude-tag`
  options, so that a hook does not move to a pre-release tag such as
  `v4.0.0-alpha.8` or `10.0.0b4`. A plain `prek autoupdate` replaces the
  commits with tags and takes pre-releases, so update the hooks through
  this target.
- It sets the uv image in the `Dockerfile` to the uv release that `uv.lock`
  pins (`scripts/update-uv-version.sh`). After the target has run, that is
  also the release of the `uv-pre-commit` hook. The workflows need no
  update: their setup-uv steps install the uv release in `uv.lock`
  (`version-file: uv.lock`).

The packages that Rubin Observatory publishes are exempt from the wait, so
that a new release of Safir, for example, can be taken on the day it is
published. They are listed in `UV_COOLDOWN_EXEMPT` in the `Makefile`
(`rubin-gafaelfawr`, `rubin-repertoire`, `safir`, `safir-arq` and
`safir-logging`). To exempt another package for good, add its name to that
variable.

The weekly Periodic CI workflow refreshes `uv.lock` with `make update-deps`
before it runs the tests, so it tests the releases that the next
`make update` would take.

### When the wait blocks a release you need

`make update-deps` cannot take a release that is less than seven days old
unless the package is exempt. You see that in two ways:

- A `pyproject.toml` requires such a release, because you or a Dependabot
  security update raised a requirement. `make update-deps` stops with
  "No solution found", and the Python jobs of the Periodic CI workflow fail
  at their "Update dependencies" step, until the release is seven days old.
- `uv.lock` holds such a release and no `pyproject.toml` requires it, for
  example after a Dependabot security update of a package that only
  `uv.lock` names. `make update-deps` moves the package back to an older
  release. Running `uv lock --upgrade-package <name>` after the target
  takes the newer release again, but only until the next run.

To keep the release, exempt the package for now and pin it, in one commit:

1. In the `Makefile`, below the `UV_COOLDOWN_EXEMPT` list:

   ```make
   # Temporary: example-package 1.2.3 (released 2027-01-05).
   # Remove with its constraint in pyproject.toml after 2027-01-12:
   # https://github.com/lsst-sqre/docverse/issues/<number>
   UV_COOLDOWN_EXEMPT += example-package
   ```

2. In the root `pyproject.toml`, add a `[tool.uv]` table above
   `[tool.uv.workspace]`:

   ```toml
   [tool.uv]
   # Temporary: see UV_COOLDOWN_EXEMPT in the Makefile.
   constraint-dependencies = ["example-package==1.2.3"]
   ```

   Docverse is a uv workspace, so the constraint goes in the root file and
   not in `client/pyproject.toml`. It applies to the server and the client.
   If the table or the key is already there, add the entry to it.

   The pin is needed. An exempt package gets its newest release with no
   wait, so without the pin a later `make update-deps` could take a
   release that is newer than the one you checked.

3. Open an issue to remove both, and link it in the `Makefile` comment.

Then run `make update-deps`, or `uv lock` to change nothing else, and
commit `uv.lock` with the two files. `uv.lock` records the constraint, and
the `uv-lock` lint hook and the `--locked` commands in CI fail when the two
differ.

When the release is seven days old, delete the `+=` line and the
constraint, and run `make update-deps`.

### Dependabot

Dependabot opens grouped pull requests each month (`.github/dependabot.yml`).
For every update it waits seven days after a release, as `make update-deps`
does. Dependabot security updates do not wait.

- `uv` updates `uv.lock`, and `pyproject.toml` where a version constraint
  has to change, for the dependencies that `pyproject.toml` names. A package
  that is only in `uv.lock` changes with a Dependabot security update or
  with `make update-deps`.
- `pre-commit` updates the hooks in `.pre-commit-config.yaml`: the pinned
  commit and the tag in its comment together.
- `github-actions`, `npm` (for `cloudflare-worker/`) and `docker` (the
  Python base image) update the actions, the worker's dependencies and the
  base image.

Dependabot does not update the uv image in the `Dockerfile`. It changes
with `make update-deps` only. After a Dependabot pull request, the uv in
`uv.lock`, which the jobs install, or the `uv-pre-commit` hook can therefore
be newer than the uv in the image. No job compares these versions, and the
next `make update-deps` brings them to the same release.

## Client package and releases

The Python client in `client/` is a uv workspace member that is published
to PyPI as [`docverse`](https://pypi.org/project/docverse/). The server is
released as a container image and is not published to PyPI.

### Building and checking the client package

```bash
uv run --only-group=nox nox -s packaging
```

The `packaging` session builds the client's sdist and wheel into `dist/`
and checks them. It runs the same steps as the `Build client package`
(`client-package`) job in `.github/workflows/ci.yaml`, which runs on every
CI run, including the one that a release starts:

1. Export the pinned build tools from `uv.lock` to a constraints file
   (`uv export --locked --package docverse --only-group=build`).
2. Build with `uv build --package docverse --no-sources --require-hashes
   --build-constraints=<that file>`. The build fails if it needs a build
   tool that is not pinned in `uv.lock` or whose hash differs.
   `SOURCE_DATE_EPOCH` is set to the time of the last commit, so two builds
   of one commit with the same build tools give a byte-identical wheel. The
   sdist still differs from build to build, because setuptools does not
   apply `SOURCE_DATE_EPOCH` to it.
3. Run `check-wheel-contents` on the wheel and `twine check --strict` on
   the sdist and wheel.

Two dependency groups pin the tools for these steps in `uv.lock`:

- `build`, in `client/pyproject.toml`, repeats the client's
  `[build-system] requires`. **Keep the two lists the same.** If a
  requirement is added to `[build-system] requires` and not to the `build`
  group, the build stops with "no trusted hash was provided" until the
  group is updated and `uv lock` is run.
- `packaging`, in the root `pyproject.toml`, holds `check-wheel-contents`
  and `twine`.

The pins are updated with the rest of `uv.lock` (see
[Updating dependencies](#updating-dependencies)). The weekly Periodic CI
workflow builds the client with the newest build tools and not the pinned
ones, to give early notice when a new setuptools or setuptools_scm release
breaks the build.

### Releasing the client

A client release is a GitHub release with a `client/X.Y.Z` tag; server
releases use `server/X.Y.Z`. Publishing a client release starts a CI run
in which:

1. `Build client package` builds the sdist and wheel from the tag, stores
   them as the `client-dist` artifact, and checks them.
2. `Upload client to PyPI` waits for a reviewer to approve the `pypi`
   environment, then uploads that artifact to PyPI. The package is not
   built a second time. The artifact is kept for 30 days, so the upload
   can be approved, or re-run after a failure, within that time.

If the build, a package check or one of the lint, typing and test jobs
fails, `Upload client to PyPI` does not run and nothing is published.
Release tags cannot be moved or deleted, so the fix goes to `main` and is
released as the next version. To avoid that, confirm that CI passed on the
commit to be tagged before publishing the release.

## Application metrics

Docverse publishes Sasquatch application metrics (SQR-112) through a Safir
`EventManager`. The metrics configuration is selected from the environment
by `metrics_configuration_factory`:

- `METRICS_APPLICATION` — application name reported on every event
  (`docverse`).
- `METRICS_ENABLED` / `METRICS_MOCK` — select the manager variant. In
  production set `METRICS_ENABLED=true`. In tests set `METRICS_MOCK=true`
  with `METRICS_ENABLED=false` to use an in-memory mock manager (this is
  what the nox `test` session sets). With neither mock nor disabled
  selected, the Kafka-backed manager is used.
- `KAFKA_*` — Kafka connection settings (bootstrap servers, security
  protocol, and any TLS material) used when metrics are enabled.
- `SCHEMA_MANAGER_*` — the Confluent-compatible schema-registry URL used to
  register and evolve the event Avro schemas.

The event catalog, with every event's fields, the InfluxDB tags Phalanx
configures, and example queries, is [`docs/metrics.md`](docs/metrics.md).

Events publish to the `lsst.square.metrics.events.docverse` topic. The
`phalanx-docverse` deployment is responsible for supplying the `KAFKA_*` /
`SCHEMA_MANAGER_*` values and for registering that topic in Sasquatch;
that work is tracked separately from this repository.
