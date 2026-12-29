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

The pins are updated with the rest of `uv.lock` by `make update-deps`.
Dependabot does not update `uv.lock` in this repository. `make update-deps`
also sets `UV_VERSION` in the workflows to the uv release in `uv.lock`,
which is the uv that every job installs. The weekly Periodic CI workflow
builds the client with the newest build tools and not the pinned ones, to
give early notice when a new setuptools or setuptools_scm release breaks
the build.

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

If the build or a package check fails, `Upload client to PyPI` does not
run and nothing is published. Release tags cannot be moved or deleted, so
the fix goes to `main` and is released as the next version. To avoid
that, confirm that `Build client package` passed on the commit to be
tagged, or run the `packaging` session on it, before publishing the
release.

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
