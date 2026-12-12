import io
import unittest
from pipeline import FeedBlockedError, IdempotencyLedger, assert_not_waf_challenge, stream_filter_and_score


class TestStreamingPipeline(unittest.TestCase):
    def test_streaming_filters_and_scores_accurately(self):
        csv_data = (
            "item_id,price,metric\n"
            "alpha item,25,500\n"
            "too expensive,99,9999\n"
            "bad row,not_a_number,100\n"
            "low score,25,10\n"
        )
        recs, stats = stream_filter_and_score(io.StringIO(csv_data), min_score=80.0, max_price=50.0)
        self.assertEqual(stats["scanned"], 4)
        self.assertEqual(stats["malformed"], 1)
        self.assertEqual(stats["passed"], 1)
        self.assertEqual(recs[0].key, "alpha item")
        self.assertEqual(recs[0].canonical_url, "https://example.com/item/alpha%20item")

    def test_waf_challenge_fails_fast(self):
        html_stub = "<!DOCTYPE html><html><title>Just a moment...</title><script src='cf-chl-123'></script></html>"
        with self.assertRaises(FeedBlockedError):
            stream_filter_and_score(io.StringIO(html_stub))

    def test_tiny_stub_fails_fast(self):
        with self.assertRaises(FeedBlockedError):
            assert_not_waf_challenge("ok")

    def test_idempotency_ledger_deduplicates(self):
        ledger = IdempotencyLedger(":memory:")
        self.assertTrue(ledger.claim("alerts", "sku-001"))
        self.assertFalse(ledger.claim("alerts", "sku-001"))
        self.assertTrue(ledger.claim("alerts", "sku-002"))
        ledger.close()


if __name__ == "__main__":
    unittest.main()
