.PHONY: init
init:
	uv sync --frozen --all-groups
	uv run --only-group=lint prek install

.PHONY: update
update: update-deps init

# Packages that Rubin Observatory publishes. "make update-deps" takes a new
# release of these right away, without the seven-day wait.
UV_COOLDOWN_EXEMPT = rubin-gafaelfawr rubin-repertoire safir safir-arq \
    safir-logging

# Updates every package in uv.lock, every prek hook and the uv version in the
# workflows and the Dockerfile to the newest release that is at least seven
# days old. This is the same wait as the cooldown of the "uv" and
# "pre-commit" updates in .github/dependabot.yml.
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
.PHONY: update-deps
update-deps:
	uv lock --upgrade --exclude-newer "7 days" \
	    $(foreach pkg,$(UV_COOLDOWN_EXEMPT),--exclude-newer-package $(pkg)=false)
	uv lock
	uv run --only-group=lint prek autoupdate --freeze --cooldown-days 7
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
