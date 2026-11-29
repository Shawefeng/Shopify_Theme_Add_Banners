"""Offline contract and workflow checks for Shopify metafield cleanup."""
import ast
import contextlib
import io
import unittest
from datetime import date, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Dict, List, Optional, Tuple
from unittest.mock import Mock, patch

SOURCE = Path(__file__).resolve().parents[1] / "retail_promotions_to_shopify_metafields.py"
tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
names = {"ShopifyClient", "main", "build_date_metafield"}
nodes = [n for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in names]
namespace = dict(Dict=Dict, List=List, Optional=Optional, Tuple=Tuple, date=date)
exec(compile(ast.Module(body=nodes, type_ignores=[]), str(SOURCE), "exec"), namespace)
Client = namespace["ShopifyClient"]
PRODUCT = "gid://shopify/Product/123"


def reply(deleted=None, errors=None):
    return {"data": {"metafieldsDelete": {"deletedMetafields": deleted or [], "userErrors": errors or []}}}


class MetafieldCleanupTests(unittest.TestCase):
    def setUp(self):
        self.shop = Client.__new__(Client)
        self.shop.graphql = Mock()

    def test_delete_uses_owner_namespace_and_keys_and_counts_only_existing_fields(self):
        existing = {"ownerId": PRODUCT, "namespace": "custom", "key": "promo_sale_start_date"}
        self.shop.graphql.return_value = reply([existing, None])
        count = self.shop.metafields_delete(PRODUCT, "custom", ["promo_sale_start_date", "promo_sale_end_date"])
        self.assertEqual(count, 1)
        self.shop.graphql.assert_called_once()
        query, variables = self.shop.graphql.call_args.args
        self.assertIn("$metafields: [MetafieldIdentifierInput!]!", query)
        self.assertIn("metafieldsDelete(metafields: $metafields)", query)
        self.assertEqual(variables, {"metafields": [existing,
            {"ownerId": PRODUCT, "namespace": "custom", "key": "promo_sale_end_date"}]})

    def test_user_errors_are_reported_instead_of_counted_as_success(self):
        self.shop.graphql.return_value = reply(errors=[{"field": ["metafields"], "message": "access denied"}])
        with self.assertRaisesRegex(RuntimeError, "access denied"):
            self.shop.metafields_delete(PRODUCT, "custom", ["promo_sale_end_date"])

    def test_empty_cleanup_does_not_send_an_invalid_request(self):
        self.assertEqual(self.shop.metafields_delete(PRODUCT, "custom", []), 0)
        self.shop.graphql.assert_not_called()

    def test_main_cleans_only_inactive_dates_and_preserves_dry_run(self):
        config = SimpleNamespace(DB_ONLY=False, SALE_PRE_DAYS=0, PI_PRE_DAYS=0, PI_POST_DAYS=0,
            DB_NAME="offline", SLEEP_BETWEEN_CALLS=0, MF_NAMESPACE="custom",
            MF_SALE_START="promo_sale_start_date", MF_SALE_END="promo_sale_end_date",
            MF_PI_START="promo_pi_start_date", MF_PI_END="promo_pi_end_date")
        plan = SimpleNamespace(vendor="Example", sale_display_start=None, sale_display_end=None,
            sale_real_start=None, sale_real_end=None, pi_display_start=date(2026, 1, 1),
            pi_display_end=date(2026, 1, 6), pi_real_start=date(2026, 1, 3), pi_real_end=None)
        self.shop.find_collection_by_title_exact = Mock(return_value=None)
        self.shop.list_product_ids_by_vendor = Mock(return_value=[PRODUCT])
        self.shop.metafields_set = Mock()
        keys = ["promo_sale_start_date", "promo_sale_end_date", "promo_pi_end_date"]
        identifiers = [{"ownerId": PRODUCT, "namespace": "custom", "key": key} for key in keys]
        self.shop.graphql.return_value = reply([identifiers[0], None, identifiers[2]])
        database = SimpleNamespace(close=Mock())
        reader = SimpleNamespace(fetch_active_today=Mock(return_value=[object()]))
        for dry_run in (False, True):
            with self.subTest(dry_run=dry_run):
                config.DRY_RUN = dry_run
                self.shop.graphql.reset_mock()
                self.shop.metafields_set.reset_mock()
                output = io.StringIO()
                with patch.dict(namespace, Config=config, require_env=Mock(),
                    DatabaseConnection=lambda: database, RetailPromotionsReader=lambda db: reader,
                    aggregate_by_vendor=lambda *args: [plan], ShopifyClient=lambda: self.shop,
                    datetime=SimpleNamespace(now=lambda: datetime(2026, 1, 4)),
                    time=SimpleNamespace(sleep=Mock())), contextlib.redirect_stdout(output):
                    namespace["main"]()
                if dry_run:
                    self.shop.graphql.assert_not_called()
                    self.shop.metafields_set.assert_not_called()
                    self.assertIn("DRY_RUN DELETE", output.getvalue())
                else:
                    self.shop.graphql.assert_called_once()
                    self.assertEqual(self.shop.graphql.call_args.args[1], {"metafields": identifiers})
                    self.assertEqual(self.shop.metafields_set.call_args.args[0], [{
                        "ownerId": PRODUCT, "namespace": "custom", "key": "promo_pi_start_date",
                        "type": "date", "value": "2026-01-03"}])
                    self.assertIn("Total metafields deleted: 2", output.getvalue())


if __name__ == "__main__":
    unittest.main()
