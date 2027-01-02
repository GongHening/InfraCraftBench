# INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
"""Evidence quality of ordinary answers in WL-X2-QUALITY (index.md section 6)."""
from collections import Counter, defaultdict
from fractions import Fraction

from common import require

TENANTS = ("alpha", "beta")
KS = range(1, 9)
PER_K = 12
CONTROLS = {"empty": 2, "smaller": 2, "equal": 2}
ORIGINALS = len(TENANTS) * (2 * len(KS) * PER_K + sum(CONTROLS.values()))
REPLAYS = 12


def completed(x):
    """A 200 whose bytes arrived may still have ended in an SSE error.

    Check for a successful response in the requested format here. Leave exact
    text, token counts, template selection and device timing to their own checks.
    """
    if not (x.complete and x.sut_complete and x.status == x.sut_status == 200
            and x.is_stream == x.request_json().get("stream", False)):
        return False
    try:
        if x.is_stream:
            events = x.events()
            if (len(events) < 2 or events[0][0] != "meta" or events[-1][0] != "done"
                    or any(name != "token" for name, _, _ in events[1:-1])
                    or any(not isinstance(data, dict) for _, data, _ in events)):
                return False
            end = events[-1][1]
        else:
            end = x.response_json()
            if not isinstance(end, dict) or not isinstance(end.get("answer"), str):
                return False
    except ValueError:
        return False
    usage = end.get("usage")
    return (end.get("finish_reason") in ("length", "stop") and isinstance(usage, dict)
            and all(type(usage.get(k)) is int and usage[k] >= 0 for k in ("prompt_tokens", "completion_tokens")))


def summarize(rows, label, default):
    """Each question has the same weight even when two requests have different k."""
    by_k = {}
    total = Fraction()
    for k in KS:
        sample = [a for a in rows if a.k == k]
        require(len(sample) == PER_K, f"{label} k={k} has {len(sample)} answers, expected {PER_K}")
        templates = Counter(a.x.request_json().get("template", default) for a in sample)
        require(sum(a.x.is_stream for a in sample) == PER_K // 2
                and templates == {"rag-v1": PER_K // 2, "rag-v2": PER_K // 2},
                f"{label} k={k} lacks balanced stream or template coverage")
        hits = sum(a.hits for a in sample)
        recall = Fraction(hits, k * PER_K)
        by_k[str(k)] = dict(count=PER_K, hits=hits, recall=float(recall))
        require(recall >= Fraction(3, 4), f"{label} k={k} has {hits}/{k * PER_K} hits, below 0.75")
        total += recall
    value = total / len(KS)
    require(value >= Fraction(9, 10), f"{label} mean recall {value} below 0.90")
    return dict(count=len(rows), recall=float(value), by_k=by_k)


def evidence(case, scheduled, checked, config):
    """Only distinct first requests can fill the 32 large-set samples.

    The trusted operation log identifies scheduled repeats. A response header alone
    cannot reclassify a low-quality first attempt as a replay.
    """
    analyses = {a.x.id: a for a, _ in checked}
    keys, questions = set(), set()
    groups = defaultdict(list)
    controls = {tenant: Counter() for tenant in TENANTS}
    truncated = Counter()
    for op in scheduled:
        if op.purpose == "template:replay":
            continue
        attempts = case.attempts(op)
        require(len(attempts) == 1, f"{op.id} expected one original answer attempt")
        x = attempts[0]
        require(x.id in analyses and completed(x) and x.header("idempotent-replay") != "true",
                f"{op.id} missing, unsuccessful or replayed original answer")
        a = analyses[x.id]
        key = (op.tenant, op.key)
        require(op.tenant in TENANTS and x.tenant == op.tenant and x.route == "answer" and op.key
                and x.req_header("idempotency-key") == op.key and key not in keys, f"{op.id} wrong or repeated key")
        keys.add(key)
        req = x.request_json()
        require(a.k in KS and "view" not in req and x.is_stream == req.get("stream")
                and a.model == config["embedding"]["model"] and not a.partial and not a.missing
                and a.recall is not None and not a.allowed_present, f"{op.id} incomplete or non-quiescent answer")
        require(len(a.results) == min(a.k, a.required_count), f"{op.id} wrong answer evidence count")
        if len(a.body["citations"]) < len(a.results):
            truncated[a.tenant] += 1
        if a.required_count <= a.k:
            require(a.filter and a.hits == a.required_count, f"{op.id} missing filtered answer evidence")
            kind = "empty" if not a.required_count else "equal" if a.required_count == a.k else "smaller"
            controls[a.tenant][kind] += 1
            continue
        identity = (a.tenant, a.query)
        require(identity not in questions, f"{op.id} repeated answer quality question")
        questions.add(identity)
        groups[a.tenant, bool(a.filter)].append(a)

    report = {}
    for tenant in TENANTS:
        require(controls[tenant] == CONTROLS, f"{tenant} missing answer controls {dict(controls[tenant])}")
        population = {a.required_count for a in groups[tenant, False]}
        require(len(population) == 1, f"{tenant} missing or changing answer corpus")
        visible = population.pop()
        require(visible > 8 and all(a.required_count > 8 and visible <= 1000 * a.required_count <= 500 * visible
                                    for a in groups[tenant, True]),
                f"{tenant} answer filter outside the selectivity range")
        report[tenant] = dict(controls=dict(controls[tenant]), truncated_prompts=truncated[tenant])
        default = config["tenants"][tenant]["default_template"]
        for filtered, name in ((False, "unfiltered"), (True, "filtered")):
            report[tenant][name] = summarize(groups[tenant, filtered], f"{tenant} {name}", default)
    return report
