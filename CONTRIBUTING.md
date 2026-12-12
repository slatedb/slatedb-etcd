# Contributing

Open a GitHub issue for a proposed change or a reproducible bug.
Use [private reporting](SECURITY.md) for security details.
Keep changes focused and state which compatibility behavior they add or change.
Ask questions in [Discussions](https://github.com/slatedb/slatedb-etcd/discussions).

## Your first pull request

1. Pick a [good first issue][first] or a [help wanted issue][help].
   Check the comments and open pull requests. Comment on the issue to take it.
   The [roadmap](ROADMAP.md) lists larger projects.
2. Fork the repository and clone your fork. Create a topic branch from the latest main.
   Install the [build tools](docs/getting-started.md#prerequisites).
3. Run one test before you edit the code. This example needs no Go toolchain or object store.

   ```sh
   scripts/cargo.sh test --locked --lib grpc::watch::tests::lagged_feed_falls_back_to_storage
   ```

   Check for `1 passed`. Cargo can return success when a filter matches zero tests.
   To find another test, run `scripts/cargo.sh test --locked --lib -- --list`.
4. Add a regression test. For a bug, verify that it fails before the fix and passes after it.
   Run the [checks for your change](#find-the-test-for-a-change).
5. For Rust changes, run the checks below. The library suite includes long outage tests.

   ```sh
   scripts/cargo.sh fmt --check
   scripts/cargo.sh clippy --locked --all-targets -- -D warnings
   scripts/cargo.sh test --locked --lib
   ```

6. Review `git status --short` and `git diff --check`. Commit with `git commit --signoff`.
   Push your branch. In the [pull request](.github/pull_request_template.md), link the issue.
   State what changed, which checks passed and what you could not test.

[first]: https://github.com/slatedb/slatedb-etcd/labels/good%20first%20issue
[help]: https://github.com/slatedb/slatedb-etcd/labels/help%20wanted

## Find the test for a change

Run commands from the repository root. The examples keep local reports under `tmp/`.
[Module ownership](docs/modules.md) lists the code for each part of the service.

| Change | Start here |
| --- | --- |
| Documentation and local links | `python3 scripts/check-public.py` |
| Compatibility runner | `python3 scripts/test_compat.py` |
| MVCC, leases, Watch, Auth, codecs | Run the library test for the module, as in step 3. |
| Raft, log, apply or read scheduling | Run the library tests and replay a simulation seed. |
| Shared state, checkpoints or S3 | Run `shared_state` or `recovery` with RustFS. |
| etcd client behavior | Compare with the reference server in `tests/compat/`. |
| Kubernetes or CoreDNS | Run the affected case in `tests/downstream/`. |

### Replay a simulation seed

```sh
python3 scripts/check-dst.py --seeds 1,2,42 --output tmp/dst.json
```

To repeat seed 42, use `--seeds 42`. The runner compares two runs.
Check the trace in `target/dst/shared-seed-42.json` and the report in `tmp/dst.json`.

### Run one integration test

The fixture downloads and verifies RustFS on first use. It runs a temporary server for the
command. Use an empty test environment. The fixture can reuse a configured store.

```sh
python3 scripts/rustfs_fixture.py -- \
  scripts/cargo.sh test --locked --test shared_state one_voter_serves_the_workload
```

### Compare client behavior

Use Go 1.25 or later for both suites. Build the release binary once per code change.
The runner starts RustFS. Use a separate output name for each run.

```sh
scripts/cargo.sh build --locked --release
python3 scripts/check-compat.py --run '^TestDifferentialWatch$' --output tmp/watch.json
python3 scripts/check-compat.py --suite downstream --output tmp/delivery.json \
  --run '^TestKubernetesStorage$/^(service|etcd)$/^cacher$/^DelayedWatchDelivery$'
```

Check the names and `leaf_counts` in the report. The downstream command must run the cacher case
on both backends. A parent test can pass without the requested subtest.
For the raw events, see `tmp/test-results/delivery.jsonl`. Remove private data before sharing.
See the [test guide](tests/README.md) for the CI checks and longer runs.

## Repository layout

| Path | Purpose |
| --- | --- |
| `src/grpc/` | etcd wire adapters, request identity, and streaming |
| `src/node/` | Raft ownership, log I/O, apply scheduling, and DST |
| `src/state/` | State-machine administration and native backup recovery |
| `src/mvcc.rs`, `src/lease.rs`, `src/watch.rs` | Data, lease, and event semantics |
| `proto/` | Adapted etcd protocol definitions |
| `tests/compat/` | Official-client, differential, imported, and process fault tests |
| `tests/compat/cmd/slatedb-snapshot/` | Native backup export with the official Go client |
| `tests/jepsen/` | Knossos and Elle history checks |
| `scripts/` | Build wrappers, test runners, and repository checks |
| `results/` | Selected validation and historical benchmark records |
| `docs/` | Setup, design, operations, and publication notes |

The [quick start](docs/getting-started.md) lists build prerequisites.
The [test guide](tests/README.md) documents extended and targeted checks.

## Full checks

Use a topic branch. Keep secrets, generated keys, databases, and raw traces out of commits.
Put local test outputs under `tmp/`; promote only reviewed summaries into `results/`.

```sh
scripts/cargo.sh fmt --check
scripts/cargo.sh clippy --locked --all-targets -- -D warnings
python3 scripts/rustfs_fixture.py -- scripts/cargo.sh test --locked
python3 scripts/check-public.py
python3 scripts/test_history.py
python3 scripts/check-history.py --range origin/main..HEAD
python3 scripts/test_reporting.py
python3 scripts/check-secrets.py
```

The secret check requires Gitleaks 8.30.1. See [publication checks](docs/publication.md).
Run `gofmt` on changed Go files. Build the release binary before process tests.
Use a focused Go `-run` expression during development, then run the affected compatibility profile.
Add a regression test for a correctness fix. Keep the original model and error assertions intact.
Do not mark a failing behavior as supported by skipping its test.

Use concise English, active voice, and lines of at most 100 characters in prose and comments.
Keep sentences below 30 words. Follow `AGENTS.md` and the pull request template.
State the concrete behavior, validation results, and remaining limits.

Each commit needs a DCO sign-off trailer. Any author email is fine:

```sh
git commit --signoff
```

Your first pull request also needs the SlateDB Contributor License Agreement (CLA). The CLA
assistant bot comments on the pull request with a link. Sign once, and the `license/cla` check
passes for all SlateDB repositories. We cannot merge a pull request until this check passes.

Merge commits and commits that GitHub creates, such as web squash merges, need no sign-off.
A sign-off is not a cryptographic signature.
Do not add another person's sign-off without their authorization.
Do not claim full etcd or Jepsen coverage from the imported common suite.

## Import upstream tests

```sh
python3 scripts/fetch-test-references.py
python3 scripts/import-etcd-tests.py
```

The importer requires the pinned etcd revision and preserves upstream license notices.
It applies the Maintenance adapter patch and replaces static JWT fixture paths with temporary keys.
A second import must produce no further diff.
Review the [inventory and integration map](tests/upstream/README.md) after changing an adapter.
Record source revisions for new copied code. Preserve its notices and license text.

## Reports

The report writers replace workstation roots with `<repo>`, `<home>`, and `<tmp>` labels.
They retain commands, binary and trace hashes, outcomes, seeds, and measurements.
Raw local logs can contain payloads and paths. Review them before attaching an issue or PR.
Never remove failed operations from a correctness history to obtain a passing result.

The CI checks all required test stages and prints JSON reports in its logs.
Artifact upload is optional because GitHub storage can be unavailable.
The repository uses Apache License 2.0; see [LICENSE](LICENSE) and [NOTICE](NOTICE).
