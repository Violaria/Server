#!/usr/bin/env python3
"""Check upstream tariffs without mutating published books. Requires beautifulsoup4."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import re

from bs4 import BeautifulSoup
from priceApis import fetch, grokApi, grokPrices, seedApi, seedPrices

ROOT = Path(__file__).resolve().parents[1]
BOOKS = ROOT / 'core/ports/priceBooks'
PAGES = {
    'OpenAI': 'https://developers.openai.com/api/docs/pricing',
    'DeepSeek': 'https://api-docs.deepseek.com/quick_start/pricing/',
    'DeepSeekCN': 'https://api-docs.deepseek.com/zh-cn/quick_start/pricing/',
    'Gemini': 'https://aistudio.google.com/docs/pricing',
    'Grok': 'https://docs.grok.com/developers/pricing',
    'Meta': 'https://dev.meta.ai/docs/pricing-rate-limits',
    'Seed': 'https://docs.byteplus.com/en/docs/modelark/model-pricing',
}


def tables(html):
    soup = BeautifulSoup(html, 'html.parser')
    return [
        [[' '.join(c.stripped_strings) for c in row.find_all(['td', 'th'])] for row in t.find_all('tr')]
        for t in soup.find_all('table')
    ]


def money(item):
    return Decimal(re.search(r'\d+(?:\.\d+)?', item)[0])


def seedDocument(text, models):
    # Read the embedded Markdown, not the unordered rich text fragments.
    doc = text.replace(r'\n', '\n').replace(r'\\-', '-').replace(r'\u003Cbr\u003E', ' ')
    start = doc.index('**Input without video**')
    end = doc.index('**Input with video**', start)
    video = doc[start:end]
    if not re.search(r'480p and 720p\s*\| 1080p\s*\| 4K', video):
        raise ValueError('Unexpected video tiers')
    for model in models:
        if model.startswith('dreamina-'):
            (line,) = [row for row in video.splitlines() if row.startswith('|' + model + ' ')]
            for metric, cell in zip(
                ['Video720pOutputTokens', 'Video1080pOutputTokens', 'Video4kOutputTokens'],
                line.split('|')[2:5],
                strict=True,
            ):
                if 'Not supported' not in cell:
                    yield model, metric, money(cell), {}
        else:
            lines = [row for row in doc.splitlines() if row.startswith('|') and model in row]
            if model.startswith('dola-seedream-'):
                (line,) = lines
                metrics = ['ImageInput', 'ImageOutputSmall', 'ImageOutputMedium', 'ImageOutputLarge']
                for key, rate in zip(metrics, re.findall(r'\$([\d.]+)', line), strict=True):
                    yield model, key, Decimal(rate), {}
            else:
                standard, batch = lines
                for line, isBatch in [(standard, False), (batch, True)]:
                    prices = re.findall(r'\$([\d.]+)', line)
                    if not isBatch:
                        del prices[2]  # cache storage
                    for key, rate in zip(['Input', 'CacheRead', 'Output'], prices, strict=True):
                        yield model, key, Decimal(rate), {'Batch': isBatch}


def rows(name, text, models):
    if name == 'Gemini':
        for model in models:
            pos = text.index(model, text.index('## Gemini 4'))
            rates = re.findall(r'\$(\d+(?:\.\d+)?)', text[pos : pos + 3800])[:3]
            for metric, val in zip(['Input', 'Output', 'CacheRead'], rates, strict=True):
                yield model, metric, Decimal(val), {}
        return
    if name == 'Seed':
        yield from seedDocument(text, models)
        return
    ts = tables(text)
    if name.startswith('DeepSeek'):
        ids = ['deepseek-flash', 'deepseek-v4-pro']
        if not all(m in ts[0][0][i + 1] for i, m in enumerate(ids)):
            raise ValueError('unexpected columns')
        for row in ts[0]:
            if len(row) < 3 or row[-3] not in ('PEAK', 'OFF-PEAK', '高峰时段', '空闲时段'):
                continue
            if len(row) >= 4:
                label = row[-4].lower()
                metric = (
                    'Output'
                    if '输出' in label or 'output' in label
                    else 'CacheRead'
                    if 'cache hit' in label or '缓存命中' in label
                    else 'Input'
                )
            for model, cost in zip(ids, row[-2:], strict=True):
                yield model, metric, money(cost), ({'Schedule': 'Peak'} if row[-3] in ('PEAK', '高峰时段') else {})
    elif name == 'Meta':
        for model in models:
            index = 0 if 'wonder' in model else 1 if 'spark' in model else 2 if '1.1' in model else 3
            for r in ts[index][1:]:
                metric = {'Cached input': 'CacheRead', 'Input': 'Input', 'Output': 'Output'}[r[0]]
                yield model, metric, money(r[1] if 'contributor' in model or index == 3 else r[-1]), {}
                if index == 3:
                    yield model, metric, money(r[-1]), {'InputAtLeast': 200001}
    else:
        for row in ts[0][2:]:
            if not row:
                continue
            key = re.sub('[^a-z0-9]+', '-', row[0].lower())
            model = next(
                (m for m in models if key == m.replace('.', '-') or key.startswith(m.replace('.', '-') + '-')), None
            )
            if name == 'Grok':
                model = row[0].split()[0]
            if model not in models:
                continue
            if name == 'Grok':
                for i, r in enumerate(row[2:8]):
                    yield (
                        model,
                        ['Input', 'CacheRead', 'Output'][i % 3],
                        money(r),
                        ({'InputAtLeast': 200000} if i >= 3 else {}),
                    )
            else:
                metrics = (
                    ['Input', 'Output', 'CacheRead', 'CacheWrite:30m', 'CacheWrite:12h']
                    if name == 'OpenAI'
                    else ['Input', 'Output', 'CacheWrite:5m', 'CacheWrite:1h', 'CacheRead']
                )
                for metric, r in zip(metrics, row[1:6]):
                    if '$' not in r:
                        continue
                    key, _, ttl = metric.partition(':')
                    yield model, key, money(r), ({'CacheTtl': ttl} if ttl else {})


def check(name, text, api=False):
    provider = 'DeepSeek' if name == 'DeepSeekCN' else name
    code = 'CNY' if name == 'DeepSeekCN' else 'USD'
    book = json.loads((BOOKS / (provider + '.json')).read_text())
    models = {m['Model']: m for m in book['Models']}
    if api:
        source = grokPrices(text) if name == 'Grok' else seedPrices(text)
        models.update({a: m for m in list(models.values()) for a in m['Aliases']})
        amounts = list(source)
        fingerprint = json.dumps(
            text['Result']['ModelPrices'] if provider == 'Seed' else amounts, sort_keys=True, default=str
        )
    else:
        amounts = list(rows(name, text, models))
        material = text.replace('\\"', '"') if provider == 'Seed' else text
        if provider == 'Seed' and not all(m in material for m in models):
            raise ValueError('missing Seed identifiers')
        visible = (
            ' '.join(BeautifulSoup(material, 'html.parser').stripped_strings)
            if provider not in ('Gemini', 'Seed')
            else material
        )
        signals = re.findall(r'(?:\$|USD\s*)\d+(?:\.\d+)?|\d+(?:\.\d+)?(?:元|%|[kK]\b)', visible)
        if not signals:
            raise ValueError('no price evidence')
        fingerprint = json.dumps(sorted(signals))
    differences = []
    seen = set()
    for model, metric, rate, conditions in amounts:
        if model not in models:
            continue
        seen.add(model)

        def applicable(r):
            w = r.get('When', {})
            return (
                r['Metric'] == metric
                and w.get('Batch', False) == conditions.get('Batch', False)
                and w.get('ServiceTier', 'standard') == 'standard'
                and w.get('Region', 'global') == 'global'
                and all(w.get(k) == conditions.get(k) for k in ['CacheTtl', 'Schedule', 'InputAtLeast'])
            )

        matched = [r for r in models[model]['Rates'] if applicable(r)]
        old = matched[0]['Amounts'][code] if len(matched) == 1 else None
        if old is None or Decimal(old) != rate:
            differences.append(
                dict(model=model, metric=metric, when=conditions, currency=code, book=old, upstream=str(rate))
            )
    if not api and seen != set(models):
        raise ValueError('incomplete model extraction')
    if len({(m, k, json.dumps(w, sort_keys=True)) for m, k, _, w in amounts}) != len(amounts):
        raise ValueError('Ambiguous price dimensions')
    if api and not seen:
        raise ValueError('empty price API response')
    return dict(
        fingerprint=sha256(fingerprint.encode()).hexdigest(),
        compared=sum(m in models for m, _, _, _ in amounts),
        differences=differences,
    )


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--fixtures', type=Path, help='Read saved public HTML or Markdown pages offline')
    ap.add_argument('--apis', action='store_true', help='Also query configured Grok and BytePlus accounts')
    ap.add_argument('--baseline', type=Path, default=Path(__file__).with_name('priceSources.json'))
    args = ap.parse_args()
    if args.fixtures and args.apis:
        ap.error('Offline fixtures cannot be combined with live authenticated API calls')
    baseline = json.loads(args.baseline.read_text()) if args.baseline.exists() else {}

    def run(name):
        try:
            text = (args.fixtures / (name + '.html')).read_text() if args.fixtures else fetch(PAGES[name])
            return name, check(name, text)
        except Exception as e:
            return name, dict(error=type(e).__name__, status=getattr(e, 'code', None))

    with ThreadPoolExecutor(4) as pool:
        result = dict(pool.map(run, PAGES))
    if args.apis:
        configured = []
        if os.getenv('XAI_API_KEY'):
            configured.append(('Grok', grokApi))
        if os.getenv('BYTEPLUS_ACCESS_KEY_ID') or os.getenv('BYTEPLUS_SECRET_ACCESS_KEY'):
            configured.append(('Seed', seedApi))
        if not configured:
            ap.error('Set XAI_API_KEY or BYTEPLUS_ACCESS_KEY_ID and BYTEPLUS_SECRET_ACCESS_KEY')
        for name, op in configured:
            try:
                result[name + 'API'] = check(name, op(), True)
            except Exception as e:
                result[name + 'API'] = dict(error=type(e).__name__, status=getattr(e, 'code', None))
    for name, data in result.items():
        if name in PAGES and 'fingerprint' in data:
            data['source'] = PAGES[name]
            data['changed'] = baseline.get(name) != {k: data[k] for k in ('compared', 'fingerprint')}
    print(json.dumps(result, indent=2))
    return int(any(d.get('error') or d.get('differences') or d.get('changed') for d in result.values()))


if __name__ == '__main__':
    raise SystemExit(main())
