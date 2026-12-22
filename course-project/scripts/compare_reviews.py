"""Compare independently completed review rows with the Java HTTP output."""
import argparse
import csv
import json
from pathlib import Path

from template_verdict import BATCH, load, require


def rows(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        return list(csv.DictReader(stream))


def score(pairs):
    counts = dict(TP=0, FP=0, TN=0, FN=0, pending=0, humanUnknown=0, machineUnknown=0)
    for expected, actual in pairs:
        if not expected:
            counts['pending'] += 1
        elif expected == 'UNKNOWN':
            counts['humanUnknown'] += 1
        elif actual == 'UNKNOWN':
            counts['machineUnknown'] += 1
        else:
            key = ('T' if expected == actual else 'F') + ('P' if actual == 'TRUE' else 'N')
            counts[key] += 1

    def ratio(a, b):
        return round(a / b, 4) if b else None

    n = sum(counts[k] for k in ('TP', 'FP', 'TN', 'FN'))
    tp = counts['TP']
    return {**counts, 'coverage': ratio(n, len(pairs)), 'precision': ratio(tp, tp + counts['FP']),
            'recall': ratio(tp, tp + counts['FN']), 'accuracy': ratio(tp + counts['TN'], n)}


def compare(path):
    machine = load(BATCH / 'static-matches.json')
    labels = rows(path)
    form = {r['case']: r for r in rows(BATCH / 'manual-review.csv')}
    require(len(labels) == len(form) and {r['case'] for r in labels} == set(form) == set(machine),
            'Expected five distinct lab cases')
    result = {}
    for human, auto in [('applicable', 'applicability'), ('staticRisk', 'defectConditions')]:
        pairs = []
        for row in labels:
            key = row['case']
            require(all(row[f] == form[key][f] for f in ('templateVersion', 'revision', 'roles')),
                    'Wrong scope for ' + key)
            value = row[human].strip().upper()
            require(value in ('', 'TRUE', 'FALSE', 'UNKNOWN'), 'Invalid label for ' + key)
            if value:
                require(row['reviewer'].strip() and row['reason'].strip(), 'Missing reviewer/reason for ' + key)
            pairs.append((value, machine[key][auto]))
        result[human] = score(pairs)
    return result


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('csv', type=Path, nargs='?', default=BATCH / 'manual-review.csv')
    print(json.dumps(compare(parser.parse_args().csv), indent=2))
