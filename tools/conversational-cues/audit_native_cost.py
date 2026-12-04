"""Read-only native receipt ledger for reviewer jobs.

See NATIVE-USAGE-AUDIT.md for invocation and accounting rules.
"""
import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path


EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
MILLISECOND = timedelta(milliseconds=1)


def summarize_calls(calls):
    """Summarize reported token deltas and count unknown calls."""
    if not isinstance(calls, list):
        raise TypeError("calls must be a list")

    known_count = 0
    unknown_count = 0
    total_input = 0
    total_cached = 0
    total_output = 0
    total_reasoning = 0

    for item in calls:
        if not isinstance(item, dict):
            unknown_count += 1
            continue

        tokens = item.get('tokens')
        if not isinstance(tokens, dict):
            unknown_count += 1
            continue

        status = tokens.get('status')
        if status != "REPORTED":
            unknown_count += 1
            continue

        delta = tokens.get('delta')
        if not isinstance(delta, dict):
            unknown_count += 1
            continue

        required_keys = ('inputTokens', 'cachedInputTokens', 'outputTokens', 'reasoningOutputTokens')
        if not all(key in delta for key in required_keys):
            unknown_count += 1
            continue

        input_val = delta['inputTokens']
        cached_val = delta['cachedInputTokens']
        output_val = delta['outputTokens']
        reasoning_val = delta['reasoningOutputTokens']

        # Ensure exact Python ints (exclude bool) and non-negative
        valid_tokens = all(type(v) == int and v >= 0 for v in [input_val, cached_val, output_val, reasoning_val])
        if not valid_tokens:
            unknown_count += 1
            continue

        # Check inequalities
        if cached_val > input_val or reasoning_val > output_val:
            unknown_count += 1
            continue

        known_count += 1
        total_input += input_val
        total_cached += cached_val
        total_output += output_val
        total_reasoning += reasoning_val

    uncached_total = total_input - total_cached

    return {
        "calls": len(calls),
        "known_calls": known_count,
        "unknown_calls": unknown_count,
        "input": total_input,
        "cached": total_cached,
        "uncached": uncached_total,
        "output": total_output,
        "reasoning": total_reasoning
    }

def reviewer_busy_time(calls, window_start_ms, window_end_ms):
    """Measure wall time inside a half-open interval using closed call evidence."""
    if not isinstance(calls, list):
        raise TypeError("calls must be a list")
    if type(window_start_ms) is not int or type(window_end_ms) is not int:
        raise TypeError("window bounds must be exact ints")
    if window_start_ms >= window_end_ms:
        raise ValueError("window start must be less than end")

    known_calls = 0
    unknown_calls = 0
    in_window_calls = 0
    events = []  # (timestamp, delta), with +1 for start and -1 for end.

    for call in calls:
        if not isinstance(call, dict) or call.get('terminal_observed') is not True:
            unknown_calls += 1
            continue
        started_ms = call.get('started_ms')
        finished_ms = call.get('finished_ms')
        if type(started_ms) is not int or type(finished_ms) is not int or started_ms >= finished_ms:
            unknown_calls += 1
            continue

        known_calls += 1
        start = max(started_ms, window_start_ms)
        end = min(finished_ms, window_end_ms)
        if start < end:
            in_window_calls += 1
            events.append((start, 1))
            events.append((end, -1))

    # Sort events. Time ascending. Tie-break: Type (-1 ends) before (+1 starts).
    events.sort()

    busy_ms = 0
    overlap_ms = 0
    peak_concurrency = 0
    current_conc = 0
    prev_time = None

    for t, delta in events:
        if prev_time is not None and t > prev_time:
            duration = t - prev_time
            if current_conc >= 1:
                busy_ms += duration
            if current_conc >= 2:
                overlap_ms += duration
            if current_conc > peak_concurrency:
                peak_concurrency = current_conc

        current_conc += delta
        prev_time = t

    return {
        "known_calls": known_calls,
        "unknown_calls": unknown_calls,
        "in_window_calls": in_window_calls,
        "busy_ms": busy_ms,
        "overlap_ms": overlap_ms,
        "peak_concurrency": peak_concurrency
    }


def timestamp_ms(value):
    if not isinstance(value, str):
        return None
    try:
        stamp = datetime.fromisoformat(value)
        if stamp.utcoffset() is not None:
            return (stamp - EPOCH) // MILLISECOND
    except (ValueError, OverflowError):
        pass
    return None


def observed_interval(turn):
    if isinstance(turn, dict) and turn.get('terminal_observed') is True:
        start = timestamp_ms(turn.get('started_at'))
        end = timestamp_ms(turn.get('finished_at'))
        if start is not None and end is not None and start < end:
            return dict(terminal_observed=True, started_ms=start, finished_ms=end)
    return None


def timing_summary(intervals):
    known = [interval for interval in intervals if interval is not None]
    if not known:
        return dict(window_start_ms=None, window_end_ms=None, known_calls=0, unknown_calls=len(intervals),
                    in_window_calls=0, busy_ms=0, overlap_ms=0, peak_concurrency=0)
    start = min(interval['started_ms'] for interval in known)
    end = max(interval['finished_ms'] for interval in known)
    return dict(window_start_ms=start, window_end_ms=end, **reviewer_busy_time(intervals, start, end))


def audit(paths):
    jobs=[];seen=set()
    intervals = []
    for path in paths:
        raw=path.read_bytes();value=json.loads(raw);usage=value.get('usage',[])
        turns=usage.get('turns',[]) if isinstance(usage,dict) else usage
        if turns is None:
            turns = []
        row = {
            'job': path.parent.name,
            'receipt': str(path),
            'sha256': hashlib.sha256(raw).hexdigest(),
            'kind': value.get('review_kind', 'growth'),
            'status': value.get('status'),
            'submitted_bytes': 0,
            'seconds': 0,
            **summarize_calls(turns),
        }
        for turn in turns:
            intervals.append(observed_interval(turn))
            if not isinstance(turn, dict):
                continue
            ident = turn.get('turn_id')
            if ident and ident in seen:
                raise ValueError('Duplicate native turn across selected receipts: ' + ident)
            if ident:
                seen.add(ident)
            row['submitted_bytes'] += turn.get('submitted_utf8_bytes', 0)
            row['seconds'] += turn.get('elapsed_seconds', 0)
        jobs.append(row)
    groups={}
    for kind in sorted({r['kind'] for r in jobs}):
        rows=[r for r in jobs if r['kind']==kind]
        keys=('calls','known_calls','unknown_calls','submitted_bytes','seconds','input','cached','uncached','output','reasoning')
        groups[kind]={'jobs':len(rows),**{k:sum(r[k] for r in rows) for k in keys}}
    return {'schema':'LUMEN-NATIVE-COST-AUDIT-1','jobs':jobs,'groups':groups,'timing':timing_summary(intervals),
        'qualification':'Recorded call deltas only. Cached input is a subset of input; reasoning is a subset of output. Unknown calls are excluded from token sums, never treated as zero. Different tasks/modes are observational, not a controlled efficiency comparison. No dollar estimate or model execution.'}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--jobs',type=Path,required=True)
    p.add_argument('--last',type=int,default=24);p.add_argument('--output',type=Path,required=True);a=p.parse_args()
    if not 1<=a.last<=256:p.error('--last must be 1..256')
    paths=sorted(a.jobs.glob('job-*/receipt.json'),key=lambda x:int(x.parent.name.split('-')[-1]))[-a.last:]
    result=audit(paths)
    with a.output.open('x',encoding='utf-8') as f:json.dump(result,f,indent=2)
    print(json.dumps(result['groups'],indent=2))
