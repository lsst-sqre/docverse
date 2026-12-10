### New features

- `BuildProcessingProgress` gains a `stale_skipped` field. It is `true` on a `build_processing` job that completed without publishing anything because a newer build for the same project, Git ref and alternate name superseded the build first, so the build is `superseded` rather than published. The key already round-tripped through `extra="allow"`; declaring it puts the flag in the generated OpenAPI schema so callers can tell this outcome apart from a real publish.

### Bug fixes

- `docverse upload` now prints a warning to stderr when the build it uploaded was superseded by a newer build and was not published. Before, a superseded build's job ended `completed`, so the command printed "Build processing complete" as if the build had been published. The command still exits 0, because supersession is a normal outcome of back-to-back uploads (PRD #904).

### Other changes

- The `superseded` descriptions on `BuildStatus` and `RetiredBuildStatus` now name the supersession scope as project, Git ref and alternate name, matching the server, which no longer lets builds of one Git ref under different alternate names supersede each other.
