# Contributing

This repository follows the `git-workflow` skill of [agent-harness](https://github.com/JorgeCostaMacia/agent-harness). Every change enters `main` through a pull request, squashed; nothing is committed or pushed to `main` directly, and the ruleset of `main` enforces it.

Remote is always `origin`.

## Working on a change

A branch from `main` with a flat name, `<name>-<YYYYMMDDHHmm>`: lowercase letters, digits, `.`, `_` and `-`, a letter or digit first.

```bash
git switch main && git pull --ff-only
git switch -c my-change-202606281530

# ... commit your work ...

git push -u origin my-change-202606281530
gh pr create --base main --title "feat: my change"
```

The title is a Conventional Commit (`feat: …`, `fix(scope): …`), because the squash turns it into the commit on `main`, and it sets the version: a breaking change (`!`) is a major, a `feat` a minor, and a `fix`, `perf` or `revert` a patch. The other types (`docs`, `ci`, `test`, `build`, `refactor`, `style`, `chore`) change nothing for consumers and make no release. A breaking change ends the description with a `BREAKING CHANGE:` paragraph: what a consumer has to do. CI checks the title, and builds, checks the format and tests.

When the checks pass, the owner merges the pull request. The merge publishes the prerelease `X.Y.Z-dev.<run>` to nuget.org. After quick merges, only the last one publishes, and its prerelease has the changes of the ones before. Then `git switch main && git pull --ff-only`, and delete the local branch with `git branch -D` (after a squash, `-d` refuses it).

## Releasing

All packages share one version, the `VersionPrefix` in the root `Directory.Build.props`. Nobody changes it by hand: [release-please](https://github.com/googleapis/release-please) keeps the release pull request open, `chore(main): release X.Y.Z`, with the new `VersionPrefix` and the `CHANGELOG.md` entry, from the titles of the pull requests merged since the last release. The owner merges it when they want a release: the run creates the tag `vX.Y.Z` and its GitHub Release, and publishes `X.Y.Z` to nuget.org.

A fix for an old major goes to a `release/<major>.x` branch, as `git-workflow` says.

## Building & testing

Packages target **.NET 10** and **.NET 11**. Build with the .NET 11 SDK, with the .NET 10 runtime installed for the `net10.0` tests. The integration tests start RabbitMQ and Postgres containers, so `dotnet test` needs Docker running.

```bash
dotnet build -c Release
dotnet test
```

Shared build settings live in the `Directory.Build.props` files: the root holds the target frameworks and the single lockstep `VersionPrefix`, and `src/` the package metadata, SourceLink and symbols; each project's `.csproj` only declares what is unique to it (`Description`, `PackageTags`, its `InternalsVisibleTo` and its references).
