#!/usr/bin/env python3
"""Validate bundled tariffs and check calendar coverage and review deadlines."""

import argparse
import json
from datetime import date, timedelta, timezone, datetime
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from jsonschema import Draft202012Validator

ROOT = Path(__file__).resolve().parents[1]
BOOKS = ROOT / 'core/ports/priceBooks'
SCHEMA = ROOT / 'vendor/armillaryProtocolRust/protocol.json'
PROVIDERS = {'DeepSeek', 'OpenAI', 'Gemini', 'Grok', 'Meta', 'Seed'}


def unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError('duplicate JSON member')
    return obj


def require(valid, message):
    if not valid:
        raise ValueError(message)


def check(book, provider, today):
    currencies = set(book['Currencies'])
    require(
        provider == book['Provider'] and len(currencies) == len(book['Currencies']), 'invalid provider or currencies'
    )
    for key, calendar in book['Calendars'].items():
        days = {date.fromisoformat(value) for value in calendar['Dates']}
        require(len(days) == len(calendar['Dates']), f'{key} has repeated dates')
        # The State Council publishes a year's arrangement in the preceding November.
        for year in sorted({today.year, (today + timedelta(days=31)).year}):
            require(any(day.year == year for day in days), f'{key} has no dates for {year}')
    for key, schedule in book['Schedules'].items():
        ZoneInfo(schedule['TimeZone'])
        require('Except' not in schedule or schedule['Except'] in book['Calendars'], f'{key} unknown calendar')
        for window in schedule['Windows']:
            require(window['Start'] < window['End'], f'{key} invalid time interval')
    intervals = {}
    for entry in book['Models']:
        model = entry['Model']
        review = date.fromisoformat(entry['CheckedOn'])
        start = entry['EffectiveFromUnixMs']
        end = entry.get('EffectiveUntilUnixMs', float('inf'))
        require(start < end, f'{model} empty interval')
        require(today - timedelta(days=90) <= review <= today, f'{model} review date {review} needs attention')
        require(model not in entry['Aliases'], f'{model} self alias')
        for kind, names in [('Model', [model]), ('Aliases', entry['Aliases']), ('Patterns', entry['Patterns'])]:
            for name in names:
                ranges = intervals.setdefault((kind, name), [])
                require(all(start >= b or a >= end for a, b in ranges), f'{name} has overlapping {kind}')
                ranges.append((start, end))
        seen = set()
        for rate in entry['Rates']:
            require(set(rate['Amounts']) == currencies and rate['Per'] in (1, 1000, 1000000), f'{model} invalid rate')
            condition = rate.get('When', {})
            if 'Schedule' in condition:
                require(condition['Schedule'] in book['Schedules'], f'{model} unknown schedule')
            key = (rate['Metric'], rate['Unit'])
            signature = (*key, json.dumps(condition, sort_keys=True))
            require(signature not in seen and (*key, '{}') not in seen, f'{model} unreachable rate')
            seen.add(signature)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--as-of', type=date.fromisoformat, default=datetime.now(timezone.utc).date())
    today = parser.parse_args().as_of
    schema = json.loads(SCHEMA.read_text())
    schema['$ref'] = '#/$defs/GatewayPriceBook'
    validator = Draft202012Validator(schema)
    require({p.stem for p in BOOKS.glob('*.json')} == PROVIDERS, 'unexpected set of bundled providers')
    for provider in sorted(PROVIDERS):
        book = json.loads((BOOKS / f'{provider}.json').read_text(), object_pairs_hook=unique)
        error = next(validator.iter_errors(book), None)
        if error:
            raise ValueError(f'{provider} {error.json_path} {error.message}')
        check(book, provider, today)
        print(provider, 'revision', book['Revision'], 'models', len(book['Models']))


if __name__ == '__main__':
    try:
        main()
    except (ValueError, ZoneInfoNotFoundError) as error:
        raise SystemExit(str(error)) from error
