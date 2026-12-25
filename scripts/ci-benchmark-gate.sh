#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

raw_out="target/benchmark-ci-gate.txt"
retry_out="target/benchmark-ci-gate-retry.txt"
regression_threshold="${BENCHMARK_MAX_REGRESSION_PERCENT:-5}"
strict_mode="${BENCHMARK_STRICT:-1}"
gated_benches_raw="${BENCHMARK_GATED_BENCHES:-quality_perf cdc_perf runtime_throughput}"
# Only these groups can fail the gate. `runtime_end_to_end/file_checkpoint` is left out on
# purpose: it is fsync-bound, and its unplanted run-to-run spread exceeds the threshold.
critical_group_prefixes_raw="${BENCHMARK_CRITICAL_GROUP_PREFIXES:-quality_perf/quality_gates cdc_perf/quality_gates cdc_perf/wasm_transform throughput/runtime_end_to_end/in_memory_checkpoint}"
allow_non_strict="${ALLOW_BENCHMARK_NON_STRICT:-0}"
bench_sample_size="${BENCHMARK_SAMPLE_SIZE:-30}"
bench_measurement_secs="${BENCHMARK_MEASUREMENT_SECS:-8}"
bench_warm_up_secs="${BENCHMARK_WARMUP_SECS:-3}"
confirm_runs="${BENCHMARK_CONFIRM_RUNS:-2}"
preheat_runs="${BENCHMARK_PREHEAT_RUNS:-1}"
baseline_commit="${BENCHMARK_BASELINE_COMMIT:-}"
baseline_artifact="${BENCHMARK_BASELINE_ARTIFACT:-}"
benchmark_require_historical_baseline="${BENCHMARK_REQUIRE_HISTORICAL_BASELINE:-1}"
benchmark_enforce_release_policy="${BENCHMARK_ENFORCE_RELEASE_POLICY:-0}"
benchmark_validate_policy_only="${BENCHMARK_VALIDATE_POLICY_ONLY:-0}"
benchmark_fallback_benches=""
# CRITERION_BASELINE: name of a saved Criterion baseline to compare against
# (stored under target/criterion/<bench>/<name>/). If unset, Criterion compares
# against the previous run. Set this in CI to a named baseline pinned to a
# reference commit to get stable regression detection across machines.
#
# BENCHMARK_SAVE_BASELINE: if set, saves the current run as a named Criterion
# baseline after measuring. Use this to update the CI reference baseline:
#   BENCHMARK_SAVE_BASELINE=ci-baseline ./scripts/ci-benchmark-gate.sh

current_commit="$(git rev-parse HEAD 2>/dev/null || true)"
git_tree_state="unknown"
sanitized_kernel="$(uname -srm)"
if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
  if git diff --quiet --ignore-submodules HEAD --; then
    git_tree_state="clean"
  else
    git_tree_state="dirty"
  fi
fi

contains_bench_target() {
  local wanted="$1"
  shift
  local bench
  for bench in "$@"; do
    if [[ "$bench" == "$wanted" ]]; then
      return 0
    fi
  done
  return 1
}

benchmark_policy_status() {
  local status="release-gate-eligible"
  local reason="strict benchmark policy satisfied"

  if [[ "$strict_mode" != "1" ]]; then
    status="non-release-local"
    reason="strict_mode must be 1"
  elif awk -v val="$regression_threshold" 'BEGIN { exit (val + 0 <= 5 ? 0 : 1) }'; then
    true
  else
    status="non-release-local"
    reason="threshold_percent must be <= 5"
  fi

  if [[ "$status" == "release-gate-eligible" ]]; then
    if ! contains_bench_target "quality_perf" "${gated_benches[@]}"; then
      status="non-release-local"
      reason="gated_benches must include quality_perf"
    elif ! contains_bench_target "cdc_perf" "${gated_benches[@]}"; then
      status="non-release-local"
      reason="gated_benches must include cdc_perf"
    elif [[ -z "$current_commit" ]]; then
      status="non-release-local"
      reason="current git commit must be available"
    elif [[ -z "$baseline_commit" ]]; then
      status="non-release-local"
      reason="baseline_commit must be set"
    elif [[ "$benchmark_require_historical_baseline" == "1" && "$baseline_commit" == "$current_commit" ]]; then
      status="non-release-local"
      reason="baseline_commit must reference a prior commit"
    elif [[ "$benchmark_require_historical_baseline" == "1" ]] && ! git merge-base --is-ancestor "$baseline_commit" "$current_commit" >/dev/null 2>&1; then
      status="non-release-local"
      reason="baseline_commit must be an ancestor of current commit"
    elif [[ -z "$baseline_artifact" ]]; then
      status="non-release-local"
      reason="baseline_artifact must be set"
    elif [[ "$benchmark_require_historical_baseline" == "1" && "$baseline_artifact" == "BENCHMARK_REPORT.md" ]]; then
      status="non-release-local"
      reason="baseline_artifact must reference immutable baseline evidence"
    elif [[ "$git_tree_state" != "clean" ]]; then
      status="non-release-local"
      reason="git tree must be clean for release baseline evidence"
    fi
  fi

  echo "$status|$reason"
}

if [[ "$strict_mode" != "1" && "$allow_non_strict" != "1" ]]; then
  echo "Refusing non-strict benchmark gate. Set ALLOW_BENCHMARK_NON_STRICT=1 to override intentionally."
  exit 1
fi

IFS=' ' read -r -a gated_benches <<< "$gated_benches_raw"
IFS=' ' read -r -a critical_group_prefixes <<< "$critical_group_prefixes_raw"

if [[ "${#gated_benches[@]}" -eq 0 ]]; then
  echo "No benchmark targets configured for gate."
  exit 1
fi

if [[ "${#critical_group_prefixes[@]}" -eq 0 ]]; then
  echo "No critical benchmark group prefixes configured for gate."
  exit 1
fi

mkdir -p target

policy_info="$(benchmark_policy_status)"
policy_status="${policy_info%%|*}"
policy_reason="${policy_info#*|}"

{
  echo "timestamp=$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
  echo "kernel=${sanitized_kernel}"
  echo "git_commit=${current_commit:-unknown}"
  echo "git_tree_state=${git_tree_state}"
  echo "baseline_commit=${baseline_commit}"
  echo "baseline_artifact=${baseline_artifact}"
  echo "require_historical_baseline=${benchmark_require_historical_baseline}"
  echo "enforce_release_policy=${benchmark_enforce_release_policy}"
  echo "rustc=$(rustc -Vv | tr '\n' ';')"
  echo "threshold_percent=${regression_threshold}"
  echo "strict_mode=${strict_mode}"
  echo "gated_benches=${gated_benches_raw}"
  echo "critical_group_prefixes=${critical_group_prefixes_raw}"
  echo "sample_size=${bench_sample_size}"
  echo "measurement_secs=${bench_measurement_secs}"
  echo "warmup_secs=${bench_warm_up_secs}"
  echo "confirm_runs=${confirm_runs}"
  echo "preheat_runs=${preheat_runs}"
  echo "report_classification=${policy_status}"
  echo "report_classification_reason=${policy_reason}"
} > target/benchmark-ci-env.txt

if [[ "$benchmark_enforce_release_policy" == "1" && "$policy_status" != "release-gate-eligible" ]]; then
  echo "Benchmark policy gate failed: ${policy_reason}" >&2
  echo "Set BENCHMARK_ENFORCE_RELEASE_POLICY=0 only for non-release/local exploratory runs." >&2
  exit 1
fi

if [[ "$benchmark_validate_policy_only" == "1" ]]; then
  echo "Benchmark policy preflight passed: ${policy_status} (${policy_reason})"
  exit 0
fi

emit_benchmark_report() {
  local report_path="BENCHMARK_REPORT.md"

  {
    echo "# Benchmark Report"
    echo
    if [[ "$policy_status" != "release-gate-eligible" ]]; then
      echo "> WARNING: This report is ${policy_status}. Do not treat it as release baseline evidence."
      echo "> Reason: ${policy_reason}."
      echo
    fi
    if [[ -n "$benchmark_fallback_benches" ]]; then
      echo "> WARNING: no historical Criterion baseline existed for: ${benchmark_fallback_benches}."
      echo ">"
      echo "> Their baseline was bootstrapped from this same commit, so the comparison"
      echo "> above is this commit against itself — run-to-run repeatability, not a"
      echo "> regression check against \`baseline_commit\`, which was never benchmarked."
      echo
    fi
    echo "Generated: $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo
    echo "## Environment"
    echo
    echo '```text'
    echo "${sanitized_kernel}"
    echo "git_commit=${current_commit:-unknown}"
    echo "git_tree_state=${git_tree_state}"
    echo "baseline_commit=${baseline_commit}"
    echo "baseline_artifact=${baseline_artifact}"
    echo "require_historical_baseline=${benchmark_require_historical_baseline}"
    echo "enforce_release_policy=${benchmark_enforce_release_policy}"
    rustc -Vv
    echo "gated_benches=${gated_benches_raw}"
    echo "critical_group_prefixes=${critical_group_prefixes_raw}"
    echo "regression_threshold_percent=${regression_threshold}"
    echo "strict_mode=${strict_mode}"
    echo "sample_size=${bench_sample_size}"
    echo "measurement_secs=${bench_measurement_secs}"
    echo "warmup_secs=${bench_warm_up_secs}"
    echo "confirm_runs=${confirm_runs}"
    echo "preheat_runs=${preheat_runs}"
    echo "report_classification=${policy_status}"
    echo "report_classification_reason=${policy_reason}"
    echo '```'
    echo
    echo "## Benchmarks"
  } > "$report_path"

  for bench in "${gated_benches[@]}"; do
    local bench_raw_out="target/benchmark-ci-gate-${bench}.txt"
    local bench_retry_out="target/benchmark-ci-gate-retry-${bench}.txt"

    {
      echo
      echo "### ${bench}"
      echo
      echo "#### Gate Run Output"
      echo
      echo '```text'
      if [[ -f "$bench_raw_out" ]]; then
        cat "$bench_raw_out"
      else
        echo "missing gate output: $bench_raw_out"
      fi
      echo '```'
    } >> "$report_path"

    if [[ -f "$bench_retry_out" ]]; then
      {
        echo
        echo "#### Retry Output"
        echo
        echo '```text'
        cat "$bench_retry_out"
        echo '```'
      } >> "$report_path"
    fi

    local preheat_file
    local preheat_index=1
    while true; do
      preheat_file="target/benchmark-ci-gate-preheat-${bench}-${preheat_index}.txt"
      if [[ ! -f "$preheat_file" ]]; then
        break
      fi
      {
        echo
        echo "#### Preheat Run ${preheat_index} Output"
        echo
        echo '```text'
        cat "$preheat_file"
        echo '```'
      } >> "$report_path"
      preheat_index=$((preheat_index + 1))
    done

    local confirm_file
    local run_index=1
    while true; do
      confirm_file="target/benchmark-ci-gate-confirm-${bench}-${run_index}.txt"
      if [[ ! -f "$confirm_file" ]]; then
        break
      fi
      {
        echo
        echo "#### Confirmation Run ${run_index} Output"
        echo
        echo '```text'
        cat "$confirm_file"
        echo '```'
      } >> "$report_path"
      run_index=$((run_index + 1))
    done
  done

  echo "Benchmark report written to $report_path"
}

record_baseline_fallback_bench() {
  local bench_name="$1"
  if [[ -z "$benchmark_fallback_benches" ]]; then
    benchmark_fallback_benches="$bench_name"
    return
  fi

  case ",$benchmark_fallback_benches," in
    *",$bench_name,"*)
      ;;
    *)
      benchmark_fallback_benches+=" $bench_name"
      ;;
  esac
}

# Bench targets, derived from `cargo metadata` rather than hand-maintained.
#
# The previous version of this was a `case` statement carrying a "keep this in sync with
# Cargo.toml" comment, and it knew only about `required-features`. It could not know about
# the owning package, and the omission mattered: `cargo bench --bench <name>` with no `-p`
# selects every default workspace member, and cargo unifies features across that whole
# set. `rustcdc-server` dev-depends on `rustcdc` with `test-harnesses`, so an unscoped
# bench build turned that feature on for `rustcdc` and tripped the release guard in
# `fault_injection`. Naming the package fixes it, and an ambiguous name is refused below.
bench_targets_table=""

load_bench_targets() {
  [[ -n "$bench_targets_table" ]] && return 0
  bench_targets_table="$(
    cargo metadata --no-deps --format-version 1 |
      jq -r '.packages[] | .name as $pkg | .targets[]
             | select(.kind | index("bench"))
             | "\($pkg)|\(.name)|\((.["required-features"] // []) | join(","))"'
  )"
  if [[ -z "$bench_targets_table" ]]; then
    echo "Failed to enumerate bench targets from cargo metadata." >&2
    exit 1
  fi
}

# Print "package|name|feat,feat" for a bench target, or fail loudly. An ambiguous name is
# an error rather than a first-match guess: picking one silently is how the unscoped build
# above stayed wrong for so long.
bench_target_row() {
  local bench_name="$1" matches count
  load_bench_targets
  matches="$(awk -F'|' -v n="$bench_name" '$2 == n' <<<"$bench_targets_table")"
  count="$(grep -c . <<<"$matches" || true)"
  if [[ -z "$matches" ]]; then
    echo "Unknown bench target '${bench_name}'. Known targets:" >&2
    awk -F'|' '{ printf "  %s (in %s)\n", $2, $1 }' <<<"$bench_targets_table" >&2
    exit 1
  fi
  if [[ "$count" -gt 1 ]]; then
    echo "Bench target '${bench_name}' exists in more than one package:" >&2
    awk -F'|' '{ printf "  %s\n", $1 }' <<<"$matches" >&2
    echo "Rename one of them, or drop it from BENCHMARK_GATED_BENCHES." >&2
    exit 1
  fi
  printf '%s\n' "$matches"
}

bench_package() { bench_target_row "$1" | cut -d'|' -f1; }

# The `--features` flag(s) a bench target needs, or empty.
bench_required_features() {
  local feats
  feats="$(bench_target_row "$1" | cut -d'|' -f3)"
  if [[ -n "$feats" ]]; then
    echo "--features $feats"
  fi
}

# `cargo bench` is a release-profile build, so `debug_assertions` is off and the guard in
# `fault_injection` refuses to compile when `test-harnesses` is enabled. That guard exists
# to keep fault injection out of *shipped* binaries; a bench harness is never shipped, and
# the feature arrives here only through a dev-dependency. Open the documented escape hatch
# for bench builds, preserving whatever RUSTFLAGS CI already set (`-D warnings`) — cargo
# reads RUSTFLAGS as one value, so appending is the only way to keep both.
bench_env() {
  printf '%s' "RUSTFLAGS=${RUSTFLAGS:+${RUSTFLAGS} }--cfg rustcdc_optimised_test_harnesses"
}

run_bench() {
  local bench_name="$1"
  local out_file="$2"
  local mode="${3:-compare}"
  local allow_missing_baseline_retry="${4:-1}"
  local baseline_args=()
  local features_arg bench_pkg
  features_arg="$(bench_required_features "$bench_name")"
  bench_pkg="$(bench_package "$bench_name")"
  local cargo_args=()
  # shellcheck disable=SC2086
  cargo_args=(env "$(bench_env)" cargo bench -p "$bench_pkg" --bench "$bench_name" $features_arg --)
  cargo_args+=(
    --sample-size "$bench_sample_size"
    --measurement-time "$bench_measurement_secs"
    --warm-up-time "$bench_warm_up_secs"
  )
  # When CRITERION_BASELINE is set, compare against a saved Criterion baseline
  # instead of the previous run. Use BENCHMARK_SAVE_BASELINE to persist a new
  # named baseline (e.g. for updating the CI reference point).
  if [[ "$mode" == "compare" && -n "${CRITERION_BASELINE:-}" ]]; then
    baseline_args=(--baseline "$CRITERION_BASELINE")
  fi
  if [[ "$mode" == "save" && -n "${CRITERION_BASELINE:-}" ]]; then
    baseline_args+=(--save-baseline "$CRITERION_BASELINE")
  elif [[ -n "${BENCHMARK_SAVE_BASELINE:-}" ]]; then
    baseline_args+=(--save-baseline "$BENCHMARK_SAVE_BASELINE")
  fi
  if (( ${#baseline_args[@]} > 0 )); then
    cargo_args+=("${baseline_args[@]}")
  fi

  set +e
  "${cargo_args[@]}" 2>&1 | tee "$out_file"
  local bench_exit_code=${PIPESTATUS[0]}
  set -e

  if [[ "$bench_exit_code" -eq 0 ]]; then
    return 0
  fi

  if [[ "$mode" == "compare" && "$allow_missing_baseline_retry" == "1" && -n "${CRITERION_BASELINE:-}" ]] \
    && rg -q "Baseline '.*' must exist before comparison is allowed" "$out_file"; then
    local bootstrap_out="target/benchmark-ci-gate-bootstrap-${bench_name}.txt"
    record_baseline_fallback_bench "$bench_name"
    echo "Criterion baseline entries missing for '${bench_name}' under '${CRITERION_BASELINE}'. Bootstrapping and retrying compare..."
    run_bench "$bench_name" "$bootstrap_out" save 0
    run_bench "$bench_name" "$out_file" compare 0
    return 0
  fi

  return "$bench_exit_code"
}

criterion_named_baseline_exists() {
  local baseline_name="$1"
  [[ -n "$baseline_name" ]] || return 1
  [[ -d target/criterion ]] || return 1

  find target/criterion -path "*/${baseline_name}/estimates.json" -print -quit | grep -q .
}

ensure_named_baseline() {
  local bench_name="$1"
  local baseline_name="${CRITERION_BASELINE:-}"

  [[ -n "$baseline_name" ]] || return 0

  if criterion_named_baseline_exists "$baseline_name"; then
    return 0
  fi

  # A bootstrapped baseline is measured from the *current* commit, so everything that
  # follows compares this commit against itself. That is a repeatability check, not a
  # regression check, and the evidence has to say so — `baseline_commit` in the report
  # names a commit this run never benchmarked.
  record_baseline_fallback_bench "$bench_name"

  local bootstrap_out="target/benchmark-ci-gate-bootstrap-${bench_name}.txt"
  echo "Bootstrapping missing Criterion baseline '${baseline_name}' for ${bench_name}..."
  echo "  Note: it is measured from HEAD, so ${bench_name} is compared against itself."
  run_bench "$bench_name" "$bootstrap_out" save

  if ! criterion_named_baseline_exists "$baseline_name"; then
    echo "Benchmark baseline bootstrap failed: Criterion baseline '${baseline_name}' was not created for ${bench_name}." >&2
    exit 1
  fi
}

run_preheat() {
  local bench_name="$1"
  local run_index="$2"
  local out_file="target/benchmark-ci-gate-preheat-${bench_name}-${run_index}.txt"
  local features_arg bench_pkg
  features_arg="$(bench_required_features "$bench_name")"
  bench_pkg="$(bench_package "$bench_name")"
  echo "Running preheat benchmark pass ${run_index} for ${bench_name} to reduce first-run jitter..."
  # shellcheck disable=SC2086
  env "$(bench_env)" cargo bench -p "$bench_pkg" --bench "$bench_name" $features_arg -- \
    --sample-size 10 --measurement-time 2 --warm-up-time 1 > "$out_file"
}

collect_regressions() {
  local in_file="$1"
  awk '
    /^[^[:space:]].*/ {
      bench = $1
    }
    /(time|change):[[:space:]]+\[\+/ {
      line = $0
      sub(/^.*\[/, "", line)
      sub(/\].*$/, "", line)
      count = split(line, parts, " ")
      upper = parts[count]
      gsub(/\+|%/, "", upper)
      next
    }
    /Performance has regressed\./ {
      if (upper == "") {
        upper = "999"
      }
      printf "%s|%s\n", bench, upper
    }
  ' "$in_file"
}

has_significant_regression() {
  local in_file="$1"
  local threshold="$2"
  local found=1

  while IFS='|' read -r bench upper; do
    [[ -z "$bench" ]] && continue
    if awk -v val="$upper" -v limit="$threshold" 'BEGIN { exit (val + 0 >= limit + 0 ? 0 : 1) }'; then
      echo "Significant regression: $bench (+$upper% >= +$threshold%)" >&2
      found=0
    else
      echo "Ignoring minor regression marker: $bench (+$upper% < +$threshold%)" >&2
    fi
  done < <(collect_regressions "$in_file")

  return "$found"
}

is_critical_group_bench() {
  local bench_name="$1"
  local prefix
  for prefix in "${critical_group_prefixes[@]}"; do
    [[ -z "$prefix" ]] && continue
    if [[ "$bench_name" == "$prefix"/* ]]; then
      return 0
    fi
  done
  return 1
}

has_significant_critical_group_regression() {
  local in_file="$1"
  local threshold="$2"
  local found=1

  while IFS='|' read -r bench_name upper; do
    [[ -z "$bench_name" ]] && continue
    if ! is_critical_group_bench "$bench_name"; then
      continue
    fi
    if awk -v val="$upper" -v limit="$threshold" 'BEGIN { exit (val + 0 >= limit + 0 ? 0 : 1) }'; then
      echo "Significant critical-group regression: $bench_name (+$upper% >= +$threshold%)" >&2
      found=0
    else
      echo "Ignoring minor critical-group regression marker: $bench_name (+$upper% < +$threshold%)" >&2
    fi
  done < <(collect_regressions "$in_file")

  return "$found"
}

# Did this bench compare against a baseline measured in this very run?
baseline_was_bootstrapped() {
  case " $benchmark_fallback_benches " in
    *" $1 "*) return 0 ;;
    *)        return 1 ;;
  esac
}

run_confirmation_bench() {
  local bench_name="$1"
  local run_index="$2"
  local out_file="target/benchmark-ci-gate-confirm-${bench_name}-${run_index}.txt"
  run_bench "$bench_name" "$out_file"
}

# One line per (run, benchmark) that regressed past the threshold, deduplicated within a
# run so a benchmark Criterion reports twice in one output still counts once.
significant_critical_group_hits() {
  local threshold="$1"
  shift
  local file
  for file in "$@"; do
    [[ -f "$file" ]] || continue
    {
      while IFS='|' read -r bench_name upper; do
        [[ -z "$bench_name" ]] && continue
        is_critical_group_bench "$bench_name" || continue
        if awk -v val="$upper" -v limit="$threshold" 'BEGIN { exit (val + 0 >= limit + 0 ? 0 : 1) }'; then
          echo "Significant critical-group regression: $bench_name (+$upper% >= +$threshold%)" >&2
          echo "$bench_name"
        else
          echo "Ignoring minor critical-group regression marker: $bench_name (+$upper% < +$threshold%)" >&2
        fi
      done < <(collect_regressions "$file")
    } | sort -u
  done
}

# "<runs> <benchmark>" for whichever critical-group benchmark regressed in the most runs.
#
# Counted per benchmark, not per run. The previous version asked only "did *something*
# regress in this run" and summed that, which is the one thing the confirmation runs
# exist to rule out: three different benchmarks each flaking once scored 3/4 and failed
# the gate as "reproducible". A regression is reproducible when the *same* benchmark
# regresses again — that is what the word means here.
worst_repeated_critical_group_regression() {
  significant_critical_group_hits "$@" | sort | uniq -c | sort -rn | head -1
}

# ── Catastrophe budgets ──────────────────────────────────────────────────────
#
# A ceiling per benchmark, in nanoseconds. No baseline, no cache, no comparison against
# another run — just "this must still finish in roughly the time it always has".
#
# Percentages against a previous run needed a machine that measures the same way twice,
# and a shared CI runner is not one: consecutive runs land on different hardware, and the
# same benchmark swings tens of percent between passes on one laptop. That gate failed
# releases at random and never caught anything.
#
# Roughly 20x the median measured on a developer laptop. That sounds absurdly loose until
# you watch one: `snapshot_10k_rows` measured 229 µs and 636 µs on the same machine, same
# commit, minutes apart — a 2.8x swing before a slower, busier CI runner is involved.
#
# So these catch a benchmark that broke by an order of magnitude — an accidental O(n^2), a
# lock held across an await, a rebuild per row — and nothing subtler. That is the whole
# intent. Tightening them to catch smaller changes turns this straight back into a gate
# that fails releases at random, which is what it replaced.
bench_budget_ns() {
  case "$1" in
    quality_perf/quality_gates/snapshot_10k_rows)        echo 5000000 ;;   # 229-636 µs measured
    quality_perf/quality_gates/stream_1k_events_target)  echo 15000000 ;;  # 518-694 µs
    cdc_perf/quality_gates/snapshot_10k_rows)            echo 5000000 ;;   # 224-245 µs
    cdc_perf/quality_gates/stream_1k_events_target)      echo 15000000 ;;  # 609-692 µs
    cdc_perf/wasm_transform/pass_through_single_event)   echo 50000 ;;     # 1.67 µs
    cdc_perf/wasm_transform/pass_through_100_events)     echo 4000000 ;;   # 170 µs
    *) echo "" ;;
  esac
}

# Fail if any budgeted benchmark in this output blew its ceiling.
check_bench_budgets() {
  local in_file="$1" failed=0 bench median_ns budget
  while IFS='|' read -r bench median_ns; do
    budget="$(bench_budget_ns "$bench")"
    [[ -n "$budget" ]] || continue
    if (( median_ns > budget )); then
      echo "FAIL: ${bench} took $(( median_ns / 1000 )) µs, ceiling is $(( budget / 1000 )) µs." >&2
      failed=1
    else
      echo "  ok: ${bench} $(( median_ns / 1000 )) µs (ceiling $(( budget / 1000 )) µs)"
    fi
  done < <(bench_medians_ns "$in_file")
  return "$failed"
}

# "<bench>|<median in whole ns>" for every benchmark in a Criterion output.
bench_medians_ns() {
  # The C locale, because macOS awk compares strings by collation order, and in a UTF-8
  # locale that finds "µs" equal to "s": every ceiling was then exceeded a millionfold.
  LC_ALL=C awk '
    /^[^[:space:]]/ { bench = $1 }
    /time:[[:space:]]+\[/ {
      line = $0
      sub(/^.*\[/, "", line)
      sub(/\].*$/, "", line)
      n = split(line, f, " ")
      if (n < 6 || bench == "") next
      value = f[3] + 0; unit = f[4]
      if      (unit == "s")  value *= 1000000000
      else if (unit == "ms") value *= 1000000
      else if (unit ~ /s$/ && unit != "ns") value *= 1000   # µs, us
      printf "%s|%d\n", bench, value
    }
  ' "$1"
}

check_unit_parsing() {
  local got want="ns|2 us|2000 ms|2000000 s|2000000000 "
  got="$(printf '%s\n        time:   [1.0 %s 2.0 %s 3.0 %s]\n' \
    ns ns ns ns us µs µs µs ms ms ms ms s s s s | bench_medians_ns /dev/stdin | tr '\n' ' ')"
  if [[ "$got" != "$want" ]]; then
    echo "Benchmark gate cannot read Criterion's units: expected '$want', got '$got'." >&2
    exit 1
  fi
}
check_unit_parsing

budget_failures=0
echo "Running benchmark regression gate..."
echo "Policy: threshold=+$regression_threshold%, strict_mode=$strict_mode"
for bench in "${gated_benches[@]}"; do
  bench_raw_out="target/benchmark-ci-gate-${bench}.txt"
  bench_retry_out="target/benchmark-ci-gate-retry-${bench}.txt"

  echo
  echo "Benchmark target: ${bench}"

  if [[ "$preheat_runs" =~ ^[0-9]+$ ]] && (( preheat_runs > 0 )); then
    for (( preheat_idx=1; preheat_idx<=preheat_runs; preheat_idx++ )); do
      run_preheat "$bench" "$preheat_idx"
    done
  fi

  ensure_named_baseline "$bench"
  run_bench "$bench" "$bench_raw_out"

  # The part of this gate that can actually fail a build. A fixed ceiling needs no
  # baseline and no second machine, so it means the same thing everywhere.
  if ! check_bench_budgets "$bench_raw_out"; then
    budget_failures=1
  fi

  # A commit cannot regress against itself. When the baseline was bootstrapped in this
  # run there is no earlier commit in the comparison, so every delta is this machine's
  # run-to-run variance — and that variance is not random: measured locally, the
  # bootstrap pass is consistently the fastest, and `snapshot_10k_rows` then "regressed"
  # in 3 of 3 confirmation runs against itself. Enforcing that would fail every release
  # for a drift the gate itself created.
  #
  # The report says plainly that no regression check was performed, so this weakens the
  # evidence without quietly weakening it.
  # Confirmation counts critical-group benchmarks only, so a gated bench with none of them
  # can never fail the gate, however far it regresses.
  if ! awk -v prefixes="$critical_group_prefixes_raw" '
      BEGIN { n = split(prefixes, p, " ") }
      { for (i = 1; i <= n; i++) if (index($0, p[i] "/") == 1) found = 1 }
      END { exit !found }' "$bench_raw_out"; then
    echo "Benchmark gate misconfigured: ${bench} is gated, but none of its benchmarks is in a"
    echo "critical group (${critical_group_prefixes_raw}), so no regression in it could fail the gate."
    exit 1
  fi

  if baseline_was_bootstrapped "$bench"; then
    echo "Not enforcing regressions for ${bench}: its baseline was bootstrapped from this"
    echo "same commit, so the comparison is run-to-run variance, not a regression."
    continue
  fi

  if rg -q "Performance has regressed\." "$bench_raw_out"; then
    echo "Potential benchmark regression detected for ${bench}; running confirmation set..."
    run_bench "$bench" "$bench_retry_out"

    confirmation_outputs=("$bench_raw_out" "$bench_retry_out")
    if [[ "$confirm_runs" =~ ^[0-9]+$ ]] && (( confirm_runs > 0 )); then
      for (( run_idx=1; run_idx<=confirm_runs; run_idx++ )); do
        run_confirmation_bench "$bench" "$run_idx"
        confirmation_outputs+=("target/benchmark-ci-gate-confirm-${bench}-${run_idx}.txt")
      done
    fi

    worst_regression="$(worst_repeated_critical_group_regression "$regression_threshold" "${confirmation_outputs[@]}")"
    significant_runs="$(awk '{ print $1 + 0 }' <<< "$worst_regression")"
    significant_runs="${significant_runs:-0}"
    worst_bench="$(awk '{ print $2 }' <<< "$worst_regression")"

    # Require a strict majority of confirmation runs to show a significant
    # critical-group regression before failing.  A hard-coded floor of 2 is
    # kept as a minimum guard; together they prevent a single noisy CI run
    # from triggering a gate failure while still catching reproducible regressions.
    total_outputs="${#confirmation_outputs[@]}"
    required_for_regression=$(( total_outputs / 2 + 1 ))
    if (( required_for_regression < 2 )); then
      required_for_regression=2
    fi

    if [[ "$strict_mode" == "1" ]]; then
      if (( significant_runs >= required_for_regression )); then
        echo "Benchmark regression gate failed: '${worst_bench}' regressed past +${regression_threshold}% in ${significant_runs}/${total_outputs} runs (required: ${required_for_regression})."
        rg -n "Performance has regressed\.|Change within noise threshold\.|No change in performance detected\." "$bench_raw_out" || true
        rg -n "Performance has regressed\.|Change within noise threshold\.|No change in performance detected\." "$bench_retry_out" || true
        for out_file in "${confirmation_outputs[@]}"; do
          [[ "$out_file" == "$bench_raw_out" || "$out_file" == "$bench_retry_out" ]] && continue
          rg -n "Performance has regressed\.|Change within noise threshold\.|No change in performance detected\." "$out_file" || true
        done
        exit 1
      fi

      echo "No single critical-group benchmark in ${bench} regressed in ${required_for_regression} of ${total_outputs} runs (worst: ${worst_bench:-none} at ${significant_runs}); treating the initial marker as noise."
      continue
    fi

    if ! has_significant_critical_group_regression "$bench_raw_out" "$regression_threshold"; then
      echo "Only minor regression markers detected for ${bench} in initial run (threshold: +$regression_threshold%)."
      continue
    fi

    if (( significant_runs >= required_for_regression )); then
      echo "Benchmark regression gate failed: '${worst_bench}' regressed on retry in ${significant_runs}/${total_outputs} runs (required: ${required_for_regression})."
      rg -n "Performance has regressed\.|Change within noise threshold\.|No change in performance detected\." "$bench_raw_out" || true
      rg -n "Performance has regressed\.|Change within noise threshold\.|No change in performance detected\." "$bench_retry_out" || true
      for out_file in "${confirmation_outputs[@]}"; do
        [[ "$out_file" == "$bench_raw_out" || "$out_file" == "$bench_retry_out" ]] && continue
        rg -n "Performance has regressed\.|Change within noise threshold\.|No change in performance detected\." "$out_file" || true
      done
      exit 1
    fi

    echo "Benchmark confirmation set for ${bench} did not reproduce significant regressions; treating first-run result as noise."
  fi
done

echo "criterion_baseline_bootstrap_fallback_benches=${benchmark_fallback_benches:-none}" >> target/benchmark-ci-env.txt

emit_benchmark_report

if (( budget_failures )); then
  echo
  echo "Benchmark gate failed: a benchmark blew its ceiling (see the FAIL lines above)." >&2
  echo "That is a tenfold margin, so this is a broken benchmark, not measurement noise." >&2
  exit 1
fi

echo "Benchmark gate passed: every budgeted benchmark is within its ceiling."
