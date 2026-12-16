# Releasing db2pq

This checklist keeps package version, git tags, and GitHub releases aligned.

To backfill a GitHub release for a version already on PyPI, reuse its tag.
If the tag is missing, verify the historical release commit against the
PyPI distribution, then create and push an annotated tag on that commit.
Follow only steps 4 and 6 below.

## 1) Prepare release content

1. Ensure `README.md` and docs are up to date.
2. Update `CHANGELOG.md`:
   - Move user-visible items from `Unreleased` to a new version section.
   - Use ISO date format (`YYYY-MM-DD`).
   - Keep `Unreleased` in place for ongoing work.

## 2) Bump version

Edit `pyproject.toml`:

```toml
[project]
version = "X.Y.Z"
```

Set `__version__` in `db2pq/__init__.py` to the same value and verify it
before tagging.

```bash
uv run --extra dev python -m pytest tests/test_version.py
```

Commit both version changes, the updated `uv.lock`, and the changelog.

## 3) Tag

Create an annotated tag on `main`:

```bash
git checkout main
git pull
git tag -a X.Y.Z -m "Release X.Y.Z"
git push origin main
git push origin X.Y.Z
```

## 4) Prepare the GitHub release

Check [GitHub Releases](https://github.com/iangow/db2pq/releases) for an
existing release or draft for `X.Y.Z`. Reuse any existing draft. For a new
draft, save the matching `CHANGELOG.md` section in a temporary file and
pass its path to the GitHub CLI.

```bash
gh release create X.Y.Z \
  --verify-tag \
  --draft \
  --title "db2pq vX.Y.Z" \
  --notes-file /path/to/release-notes.md
```

Alternatively, [create a draft on GitHub](https://github.com/iangow/db2pq/releases/new)
using the existing tag and the same notes.

## 5) Publish to PyPI (if needed)

Install the release toolchain in a dedicated environment:

```bash
python -m pip install -e '.[release]'
```

Build:

```bash
python -m build --no-isolation
```

Upload:

```bash
python -m twine upload dist/db2pq-X.Y.Z.tar.gz dist/db2pq-X.Y.Z-py3-none-any.whl
```

## 6) Publish and verify the GitHub release

Review the draft against `CHANGELOG.md` before publishing. If a newer
release is already public, add `--latest=false` to `gh release edit`.

```bash
gh release edit X.Y.Z --draft=false
gh release view X.Y.Z --json tagName,isDraft,publishedAt,url
```

Confirm that `tagName` matches the version, `isDraft` is `false` and
`publishedAt` is set. Check that the release appears on the
[public releases page](https://github.com/iangow/db2pq/releases).

## 7) Post-release

- Verify install of the released version from PyPI.
- Publish the documentation from the release commit with
  `./scripts/publish-docs.sh`. Check the [live site](https://iangow.github.io/db2pq/)
  and confirm that the API reference and examples match the released package.
- Add a new `Unreleased` section if needed.
- Bump to the next development version when you are ready.
