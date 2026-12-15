"""Provider-owned tariff APIs. Only fixed endpoints receive credentials."""

from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import hmac
import json
import os
import urllib.request as http


class NoRedirect(http.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def fetch(url, headers=None, data=None):
    request = http.Request(
        url,
        data,
        headers
        or {
            'User-Agent': 'Armillary-PriceBook/1.0',
            'Accept': 'text/markdown' if url == 'https://aistudio.google.com/docs/pricing' else 'text/html',
        },
    )
    with http.build_opener(NoRedirect()).open(request, timeout=15) as res:
        body = res.read(8 * 1024 * 1024 + 1)
        if len(body) > 8 * 1024 * 1024:
            raise ValueError('Oversize response')
        return body.decode('utf-8')


def seedApi():
    host = 'ark.ap-southeast-1.byteplusapi.com'
    query = 'Action=ListModelPrices&Version=2024-01-01'
    now = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    body = json.dumps(
        {
            'FoundationModelNames': [
                'dola-seed-2-1-turbo',
                'dola-seedream-5-5',
                'dreamina-seedance-2-5',
                'dreamina-seedance-2-5-flash',
            ],
            'Dimensions': [{'Name': 'service_type', 'Values': ['infer']}],
        }
    ).encode()
    digest = sha256(body).hexdigest()
    fields = {'content-type': 'application/json', 'host': host, 'x-content-sha256': digest, 'x-date': now}
    names = ';'.join(fields)
    canonical = '\n'.join(['POST', '/', query, ''.join(f'{k}:{v}\n' for k, v in fields.items()), names, digest])
    parts = [now[:8], 'ap-southeast-1', 'ark', 'request']
    scope = '/'.join(parts)
    text = '\n'.join(['HMAC-SHA256', now, scope, sha256(canonical.encode()).hexdigest()])
    key = os.environ['BYTEPLUS_SECRET_ACCESS_KEY'].encode()
    for part in parts:
        key = hmac.digest(key, part.encode(), 'sha256')
    signature = hmac.digest(key, text.encode(), 'sha256').hex()
    access = os.environ['BYTEPLUS_ACCESS_KEY_ID']
    fields['Authorization'] = f'HMAC-SHA256 Credential={access}/{scope}, SignedHeaders={names}, Signature={signature}'
    return json.loads(fetch('https://' + host + '/?' + query, fields, body), parse_float=Decimal)


def grokApi():
    token = os.environ['XAI_API_KEY']
    return json.loads(fetch('https://api.x.ai/v1/language-models', {'Authorization': f'Bearer {token}'}))


def grokPrices(data):
    # The API uses cents per 100 million tokens, the book USD per million.
    for model in data['models']:
        for field, metric in [('prompt', 'Input'), ('cached_prompt', 'CacheRead'), ('completion', 'Output')]:
            key = field + '_text_token_price'
            if key not in model:
                continue
            value = Decimal(model[key]) / 10000
            yield model['id'], metric, value, {}
            limit = model.get('long_context_threshold')
            if limit:
                rate = model.get(key + '_long_context', 0)
                yield model['id'], metric, Decimal(rate) / 10000 if rate else value, {'InputAtLeast': limit}


def seedPrices(data):
    for m in data['Result']['ModelPrices']:
        for group in m['PriceGroups']:
            dims = {x['Name']: x['Value'] for x in group['Dimensions']}
            if dims != {'service_type': 'infer'}:
                continue
            for item in group['PriceItems']:
                metric = {'Prompt': 'Input', 'Completion': 'Output', 'Cached Prompt': 'CacheRead'}.get(item['Label'])
                if metric and item['PriceUnitCode'] == 'K token':
                    yield m['FoundationModelName'], metric, Decimal(str(item['Price'])) * 1000, {}
