"""Run with python3 tools/testPriceSources.py. No network or credentials required."""

from decimal import Decimal
import unittest
from unittest.mock import patch

import priceApis
from priceSources import check, rows, seedDocument


class PriceSources(unittest.TestCase):
    def testGrokUnitsAndFallback(self):
        model = {
            'id': 'grok-4.7',
            'prompt_text_token_price': 20000,
            'long_context_threshold': 200000,
            'prompt_text_token_price_long_context': 0,
        }
        data = {'models': [model]}
        self.assertEqual(
            list(priceApis.grokPrices(data)),
            [('grok-4.7', 'Input', Decimal(2), {}), ('grok-4.7', 'Input', Decimal(2), {'InputAtLeast': 200000})],
        )
        (diff,) = check('Grok', data, True)['differences']
        self.assertEqual(diff['book'], '4')
        model['prompt_text_token_price_long_context'] = 40000
        self.assertFalse(check('Grok', data, True)['differences'])

    def testSeedUnitsAndUnknownDimensions(self):
        group = {
            'Dimensions': [{'Name': 'service_type', 'Value': 'infer'}],
            'PriceItems': [{'Label': 'Prompt', 'PriceUnitCode': 'K token', 'Price': Decimal('0.0005')}],
        }
        data = {'Result': {'ModelPrices': [{'FoundationModelName': 'dola-seed-2-1-turbo', 'PriceGroups': [group]}]}}
        output = check('Seed', data, True)
        self.assertEqual(output['compared'], 1)
        self.assertFalse(output['differences'])
        group['Dimensions'].append({'Name': 'window', 'Value': 'unknown'})
        with self.assertRaises(ValueError):
            check('Seed', data, True)

    def testUnsupportedAndEmptyTablesFail(self):
        with self.assertRaises(ValueError):
            list(rows('DeepSeek', '<table><tr><td>Models</td><td>unexpected</td></tr></table>', {}))
        with self.assertRaises(ValueError):
            list(seedDocument('**Input without video** |4K| **Input with video**', {}))
        with self.assertRaises(ValueError):
            check('Grok', {'models': []}, True)

    def testProviderAuthenticationIsIsolated(self):
        with (
            patch.dict(
                'os.environ',
                {'BYTEPLUS_ACCESS_KEY_ID': 'id', 'BYTEPLUS_SECRET_ACCESS_KEY': 'secret', 'XAI_API_KEY': 'sample'},
            ),
            patch.object(priceApis, 'fetch', return_value='{}') as fetch,
        ):
            priceApis.seedApi()
            url, headers, body = fetch.call_args.args
            self.assertTrue(url.startswith('https://ark.ap-southeast-1.byteplusapi.com/?Action=ListModelPrices'))
            self.assertTrue(headers['Authorization'].startswith('HMAC-SHA256 Credential=id/'))
            self.assertNotIn(b'secret', body)
            priceApis.grokApi()
            fetch.assert_called_with('https://api.x.ai/v1/language-models', {'Authorization': 'Bearer sample'})


if __name__ == '__main__':
    unittest.main()
