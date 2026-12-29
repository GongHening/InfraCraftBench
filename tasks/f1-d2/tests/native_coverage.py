"""Record each native check as the trusted grader receives and executes it."""
import hashlib
import itertools
import json
import time

from cbtools.protocols.kvp import DecodeError


class ObserveNativeChecks:
    # F1-D2, F1-D3 and F2-D2 require a real observation for every declared case,
    # even once the pass threshold has become unreachable. The native runner
    # still stops on infrastructure errors and inconclusive checks.
    all_seeds = True

    def run_test(self, test):
        self._observed_runs = []
        result = super().run_test(test)
        # Native "runs" is the planned count. Expose completed observations
        # separately, including when the runner had to stop partway through.
        result["observed_runs"] = self._observed_runs
        observed = {row["seed"] for row in self._observed_runs}
        result["missing_seeds"] = [seed for _, seed in self.case_seeds(test) if seed not in observed]
        return result

    def load_entry(self, entry):
        check = super().load_entry(entry)

        def observed(ctx):
            assertions = itertools.count()
            original = ctx.check

            def counted(*args, **kwargs):
                next(assertions)
                return original(*args, **kwargs)

            ctx.check = counted
            start = time.monotonic_ns()
            try:
                check(ctx)
            except (AssertionError, DecodeError, ConnectionError, TimeoutError):
                self._record(ctx, start, "FAIL", next(assertions))
                raise
            else:
                self._record(ctx, start, "PASS", next(assertions))
            finally:
                ctx.check = original

        return observed

    def _record(self, ctx, start, status, assertions):
        checked = time.monotonic_ns()
        check = ctx.test["id"]
        notes = json.dumps(ctx.notes, default=str)
        row = {
            "case": f"{check}/run-{ctx.run_index + 1}",
            "check": check,
            "seed": ctx.seed,
            "elapsed_ns": checked - start,
            "status": status,
            "assertions": assertions,
            "http_records": len(getattr(ctx, "records", ())),
            "observations_sha256": hashlib.sha256(notes.encode()).hexdigest(),
        }
        with (self.out.parent / "native-check-observations.jsonl").open("a") as out:
            out.write(json.dumps(row, sort_keys=True) + "\n")
        self._observed_runs.append({key: row[key] for key in ("case", "seed", "status")})
