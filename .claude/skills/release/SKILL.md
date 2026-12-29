---
name: release
description: Cut a dagster-otel release (version bump PR, tag, PyPI, GitHub Release), then check the companion package opentelemetry-instrumentation-dagster and bring it in line. Use whenever the user asks to release, publish or bump the version, and after any release, to do the companion check.
---

# Release

dagster-otel is published to PyPI by pushing a `vX.Y.Z` tag (`release.yml`,
trusted publishing). A version cannot be re-uploaded once published, so every
step that publishes waits for the user's explicit go-ahead. Merging the bump PR
and pushing the tag are two separate asks.

`gh workflow run release.yml --ref main` (a manual run) builds the package and
publishes it to TestPyPI, as a dry run of the publication. It is for a change to
`release.yml` or to the packaging, not for every release: a version goes to
TestPyPI once, so a second dry run of the same version fails (use a `.devN`
version). The same exists for opentelemetry-instrumentation-dagster.

## Steps

Before step 1, check the scheduled runs, which no commit or PR shows:
`gh run list --branch main --event schedule -L 30`. A failure there (CodeQL,
the k8s e2e) is reported to the user before anything is bumped. Also list the
open Dependabot alerts and say whether any reaches users of the package or
only `uv.lock`.

1. **Bump PR.** Branch `chore/bump-version-X.Y.Z`. Edit `CHANGELOG.md` (a new
   `## [X.Y.Z](.../releases/tag/vX.Y.Z) - <date>` section above the previous
   one; `Added` / `Changed` / `Fixed`, plus the limits of anything new) and
   `src/dagster_otel/version.py`. Feature PRs do not touch either. Run the
   tests, then open the PR with the `create-pr` skill, titled
   `Bump version to X.Y.Z (#issue, ...)`. A feature that changes nothing for
   users who do not opt in is a minor bump.

   End the section with `### Thanks`, naming every external contributor with
   the issue or PR they did, including someone whose PR was reworked or
   replaced. Check `git log vPREV..HEAD --format='%an'` and the closed PRs,
   since the git author name is often not the GitHub handle.

2. **Merge** once CI is green, only when the user says so (squash, title ending
   in the PR number).

3. **Tag and publish**, only when the user says so. Annotated tag on the merge
   commit, then push it:
   `git tag -a vX.Y.Z -m "vX.Y.Z" <sha> && git push origin vX.Y.Z`.
   Watch the `Release` run until `build` and `publish` succeed, then confirm
   `https://pypi.org/pypi/dagster-otel/json` reports the new version. The JSON is cached, so it can show the
   previous version for a few minutes. Check again before calling it a failure.

4. **GitHub Release.** `gh release create vX.Y.Z --verify-tag --latest` with the
   CHANGELOG section as the notes and a final
   `**Full Changelog**: .../compare/vPREV...vX.Y.Z` line, like the earlier ones.

5. **Check the companion package.** See below. This is part of the release, not
   an afterthought: report what you found to the user before saying the release
   is done.

6. **Follow up and look back.** Reply on issues that were waiting for the
   release, and tell contributors their change shipped. Then record the release
   in the maintainer's working notes (`TODO.md`, untracked), with two lines of
   looking back: what went wrong or was redone, and what to change in this
   skill or in how the notes are drafted. Change the skill when the answer is
   a step.

## Companion check: opentelemetry-instrumentation-dagster

`HirofumiTsuda/opentelemetry-instrumentation-dagster` (usually cloned at
`~/workspace/opentelemetry-instrumentation-dagster`) applies dagster-otel's
`@traced()` / `traced_dbt()` to the user's decorators, forwards
`tracer_provider` to `configure()`, and, since dagster-otel 0.7.0, swaps every
job's executor for `traced_executor()`. So it follows dagster-otel's behavior
closely. After each dagster-otel release:

1. **Install the new version into its venv and run its tests**, in a fresh
   venv, not the repo's own: `dagster-otel==X.Y.Z`, `dagster-dbt`, `pytest`,
   then `pytest -q`. A failure is a change in dagster-otel that reaches its
   users.
2. **Read what the release changed against what that package relies on.**
   Look at `src/opentelemetry/instrumentation/dagster/` and its `README.md` /
   `docs/design.md` for each of: the public names it imports (`traced`,
   `traced_dbt`, `configure`, `traced_executor`, `DeterministicRunIdGenerator`),
   the private behavior it depends on (the run-span marker is the job's
   `executor_def`; the run worker and every step must be instrumented), and
   claims it makes about dagster-otel (span shapes, run tags, what is written
   to run storage, the version floor).
3. **Decide the follow-up** and tell the user, one of:
   - nothing to do (say what you checked);
   - its `dagster-otel >= ...` floor in `pyproject.toml` (and `uv.lock`) must
     rise because it now needs the new release; it is also bumped in lockstep
     with a feature there;
   - its docs state something that is no longer true (for example "writes run
     tags" or a trace shape);
   - it should adopt a new feature, which is its own issue and PR.
4. **Open its PR on a branch in that repo** if one is needed (its own
   `create-pr` rules: English, `What` / `Why` / `QA` / `Ref`). Do not release
   it unless the user asks; its own version bump is a separate release.

Also remember the reverse direction: a change to dagster-otel that alters what
a step reads from `job_def.executor_def`, how the run span's id is derived, or
what `traced()` needs from the context can break that package without any test
here failing. When changing those, run its test suite against the local
dagster-otel (`uv pip install -e ~/workspace/dagster-otel` into a scratch venv)
before merging.
