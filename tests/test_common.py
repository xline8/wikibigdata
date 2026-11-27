import sys
import unittest
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'scripts'))
from common import normalize, anonymous_user, event_key

SALT = 'secure-test-secret-long-string'

class TestCommon(unittest.TestCase):
    def test_ipv4_pseudonym(self):
        a = anonymous_user('192.0.2.1', SALT)
        self.assertTrue(a.startswith('anon_'))
        self.assertEqual(a, anonymous_user('192.0.2.1', SALT))
        self.assertNotIn('192.0.2.1', a)

    def test_ipv6_and_account(self):
        self.assertTrue(anonymous_user('2001:db8::1', SALT).startswith('anon_'))
        self.assertEqual(anonymous_user('WikiEditor123', SALT), 'WikiEditor123')

    def test_normalization(self):
        event = {'id': 19, 'type': 'edit', 'wiki': 'idwiki', 'timestamp': 1750000000,
                 'user': '192.0.2.15', 'length': {'old': None, 'new': 12}}
        norm = normalize(event, SALT)
        self.assertEqual(norm['length'], {'old': None, 'new': 12})
        self.assertEqual(event_key(norm), 'idwiki:19')
        self.assertTrue(norm['user'].startswith('anon_'))

    def test_normalization_rejects_non_object_json(self):
        with self.assertRaises(TypeError):
            normalize([], SALT)

if __name__ == '__main__':
    unittest.main()
