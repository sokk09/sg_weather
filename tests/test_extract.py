import unittest
from unittest.mock import patch, Mock

from pipeline.extract import (
    Extract,
    ExtractAPIResponseError,
    ExtractHTTPError,
    ExtractRetriesExceededError,
)


class DummyConfig:
    def __init__(self, values):
        self.values = values

    def get(self, key):
        return self.values.get(key)


class TestExtractReliability(unittest.TestCase):
    def setUp(self):
        self.extract = Extract.__new__(Extract)
        self.extract.config = DummyConfig({'API_URL': 'https://example.com/api'})

    def _mock_response(self, payload, status_code=200):
        response = Mock()
        response.status_code = status_code
        response.json.return_value = payload
        return response

    @patch('pipeline.extract.time.sleep')
    @patch('pipeline.extract.requests.get')
    def test_fetch_data_retries_server_error_then_succeeds(self, mock_get, _mock_sleep):
        first = self._mock_response({}, status_code=500)
        second = self._mock_response(
            {
                'data': {
                    'stations': [{'id': 'S1'}],
                    'readings': [{'timestamp': '2025-01-01T00:00:00+08:00', 'data': []}],
                }
            },
            status_code=200,
        )
        mock_get.side_effect = [first, second]

        stations, readings = self.extract.fetch_data('2025-01-01')

        self.assertEqual(stations, [{'id': 'S1'}])
        self.assertEqual(len(readings), 1)
        self.assertEqual(mock_get.call_count, 2)

    @patch('pipeline.extract.requests.get')
    def test_fetch_data_fails_fast_on_client_error(self, mock_get):
        mock_get.return_value = self._mock_response({}, status_code=400)

        with self.assertRaises(ExtractHTTPError):
            self.extract.fetch_data('2025-01-01')

        self.assertEqual(mock_get.call_count, 1)

    @patch('pipeline.extract.requests.get')
    def test_fetch_data_raises_on_invalid_payload(self, mock_get):
        mock_get.return_value = self._mock_response({'invalid': 'shape'}, status_code=200)

        with self.assertRaises(ExtractAPIResponseError):
            self.extract.fetch_data('2025-01-01')

    @patch('pipeline.extract.time.sleep')
    @patch('pipeline.extract.requests.get')
    def test_retries_exhausted_raises_error(self, mock_get, _mock_sleep):
        import requests
        mock_get.side_effect = requests.exceptions.Timeout('network down')

        with self.assertRaises(ExtractRetriesExceededError):
            self.extract._request_with_retry('https://example.com/api', {'date': '2025-01-01'})


if __name__ == '__main__':
    unittest.main()
