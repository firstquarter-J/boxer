import ssl
import unittest
from unittest.mock import patch

from boxer.retrieval.connectors import db


class DbConnectorTlsTests(unittest.TestCase):
    def test_rds_connections_share_a_verifying_context_and_stay_read_only(self):
        hosts = (
            "example.cluster-ro-test.ap-northeast-2.rds.amazonaws.com",
            "example.cluster-ro-test.us-east-1.rds.amazonaws.com.",
        )
        with patch.object(db, "_load_pymysql") as driver:
            connect = driver.return_value.connect
            for host in hosts:
                with patch.object(db.s, "DB_HOST", host):
                    db._create_db_connection()

        first, second = (call.kwargs for call in connect.call_args_list)
        context = first["ssl"]
        self.assertIs(context, second["ssl"])
        self.assertFalse(first["ssl_disabled"])
        self.assertEqual(context.verify_mode, ssl.CERT_REQUIRED)
        self.assertTrue(context.check_hostname)
        self.assertGreater(context.cert_store_stats()["x509_ca"], 0)
        self.assertEqual(first["host"], hosts[0])
        self.assertEqual(second["host"], hosts[1].removesuffix("."))
        cursor = connect.return_value.cursor.return_value.__enter__.return_value
        self.assertEqual(cursor.execute.call_count, 2)
        cursor.execute.assert_called_with("SET SESSION TRANSACTION READ ONLY")
