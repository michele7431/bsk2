import unittest
from unittest.mock import patch
import requests
import d1_storage

class D1StorageTests(unittest.TestCase):
    def test_get_uses_expected_endpoint_and_range(self):
        with patch.object(d1_storage, "_request", return_value={"values": [["x"]]}) as call:
            result = d1_storage.build_sheets_client().spreadsheets().values().get(
                spreadsheetId="ignored", range="'Credentials'!A1:B2"
            ).execute()
        self.assertEqual(result["values"], [["x"]])
        call.assert_called_once_with(
            "/api/sheets/values:get",
            params={"range": "'Credentials'!A1:B2"},
        )

    def test_batch_get_posts_all_ranges(self):
        ranges = ["'Credentials'!A1:B2", "'Settings'!A1:B10"]
        with patch.object(d1_storage, "_request", return_value={"valueRanges": []}) as call:
            d1_storage.build_sheets_client().spreadsheets().values().batchGet(
                spreadsheetId="ignored", ranges=ranges
            ).execute()
        call.assert_called_once_with(
            "/api/sheets/values:batchGet", "POST", {"ranges": ranges}
        )

    def test_batch_update_and_append_payloads(self):
        with patch.object(d1_storage, "_request", return_value={"ok": True}) as call:
            values = d1_storage.build_sheets_client().spreadsheets().values()
            values.batchUpdate(body={"data": [{"range": "'Settings'!A2:B2", "values": [["a", "b"]]}]}).execute()
            values.append(range="'Report'!A:B", body={"values": [["x", "y"]]}).execute()
        self.assertEqual(call.call_args_list[0].args[0], "/api/sheets/values:batchUpdate")
        self.assertEqual(call.call_args_list[1].args[0], "/api/sheets/values:append")

    def test_http_error_exposes_google_client_compatible_status(self):
        response = requests.Response()
        response.status_code = 503
        response._content = b"temporary failure"
        error = d1_storage.HttpError(response)
        self.assertEqual(error.resp.status, 503)
        self.assertEqual(error.content, b"temporary failure")

if __name__ == "__main__":
    unittest.main()
