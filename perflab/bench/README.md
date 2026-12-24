# Benchmark

Compares two revisions of d8a on one machine and projects how Bolt's disk and memory use grow.

Results are at <https://d8a-tech.github.io/d8a/>.

## Start it

- **Pull request:** add the label `🪄 bench`, or comment `/bench`. Both need write access. For a pull request from a fork, use the label. The result comes as a comment.
- **Master:** every push that changes Go code is compared with the commit before it.
- **Locally:**

  ```bash
  go build -o tmp/head ./perflab/bench
  git worktree add --detach tmp/base master && rm -rf tmp/base/perflab/bench && cp -r perflab/bench tmp/base/perflab/
  (cd tmp/base && go build -o ../base-bench ./perflab/bench)
  ./tmp/head run --base tmp/base-bench --head tmp/head \
    --base-sha $(git rev-parse master) --head-sha $(git rev-parse HEAD)
  ```

  `--only worker` runs only the scenarios with that in their name. Leave the machine idle meanwhile.

## How it measures

Runners differ in speed, so results of different runs can't be compared directly. Each run therefore measures both revisions, alternately and in swapped order, and judges the change between neighbouring samples. A change counts when its 95% interval excludes zero and it is over the metric's threshold (`metricInfos` in `result.go`).

| Scenario | What it does |
|---|---|
| `receiver-*` | Sends HTTP requests to the real `receiver` command |
| `worker-*` | Lets the real `worker` command drain a queue of varied traffic: identifier conflicts, logins, campaign changes, purchases, batches, long sessions, filtered traffic |
| `storage-*` | Fills Bolt with steady traffic of one kind of session, and stops with the sessions open |

The workload is generated from a fixed seed on every run, which takes seconds. The hits carry timestamps in the year 2100 and the timing wheel follows them, so half an hour of traffic takes a few seconds. All files are in memory (`/dev/shm`), because the runners' disks are too noisy. The warehouse is `noop`, so warehouse drivers are not measured.

## Storage projection

`model.go` fits the cost of each open session, closed session and hit to the `storage-*` samples, using d8a's own step metrics. The report simulates traffic with these costs. It also shows how well the model fits, and its assumptions.

## Security

`bench.yml` runs code from pull requests with a read token and no secrets. `bench-publish.yml` has the write permissions, but runs only code from master and checks the result as untrusted input.
