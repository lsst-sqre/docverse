.PHONY: init
init:
	uv sync --frozen --all-groups
	uv run --only-group=lint prek install

.PHONY: update
update: update-deps init

# Packages that Rubin Observatory publishes. "make update-deps" takes a new
# release of these right away, without the seven-day wait.
#
# Another package can be exempt for a short time: add a
# "UV_COOLDOWN_EXEMPT += <name>" line below this list, together with a pin
# in the root pyproject.toml. See "When the wait blocks a release you need"
# in README.md for the steps.
UV_COOLDOWN_EXEMPT = rubin-gafaelfawr rubin-repertoire safir safir-arq \
    safir-logging

# Tag patterns for pre-releases, such as v4.0.0-alpha.8, 10.0.0b4, 1.0rc1 and
# 1.0.dev1. "make update-deps" does not move a prek hook to a tag that
# matches one of these patterns.
PREK_EXCLUDE_TAGS = '*-{alpha,beta,rc}*' '*[0-9]{a,b,rc}[0-9]*' '*.dev[0-9]*'

# Updates every package in uv.lock and every prek hook to the newest release
# that is at least seven days old. This is the same wait as the Dependabot
# cooldown in .github/dependabot.yml.
#
# scripts/update-uv-version.sh then sets the uv image in the Dockerfile to
# the uv release that uv.lock pins. The workflows read their uv version from
# uv.lock.
#
# The first "uv lock" records the seven-day cutoff in uv.lock. With that
# record, "uv lock --check", "uv sync --locked" and "uv export --locked" fail
# unless they get the same cutoff. The second "uv lock" removes the record
# and keeps the versions.
#
# A package in uv.lock that is not in UV_COOLDOWN_EXEMPT, and whose locked
# release is less than seven days old, moves back to an older release. To
# take a newer release of one package, run "uv lock --upgrade-package <name>"
# after this target.
#
# "--freeze" keeps each prek hook pinned to a commit in
# .pre-commit-config.yaml. Without it, "prek autoupdate" replaces the commits
# with tags.
#
# The "--exclude-tag" options keep the hooks off pre-release tags. Without
# them, "prek autoupdate" takes a pre-release when it is the newest tag.
.PHONY: update-deps
update-deps:
	uv lock --upgrade --exclude-newer "7 days" \
	    $(foreach pkg,$(UV_COOLDOWN_EXEMPT),--exclude-newer-package $(pkg)=false)
	uv lock
	uv run --only-group=lint prek autoupdate --freeze --cooldown-days 7 \
	    $(foreach tag,$(PREK_EXCLUDE_TAGS),--exclude-tag $(tag))
	./scripts/update-uv-version.sh

.PHONY: lint
lint:
	uv run --only-group=lint prek run --all-files

.PHONY: typing
typing:
	uv run --only-group=nox nox -s typing

.PHONY: test
test:
	uv run --only-group=nox nox -s test

.PHONY: run
run:
	uv run uvicorn docverse_server.main:app --reload --port 8080
