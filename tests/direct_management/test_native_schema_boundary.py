"""Check the fixture's pgoutput transaction-boundary decoder offline."""
import struct
import unittest

from native_schema_boundary import PREFIX, boundary

TOKEN = b'subscription:old=1:new=2:attempt'


def begin(xid):
    return xid, struct.pack('!cQQI', b'B', 10, 0, xid)


def message(xid, token=TOKEN, transactional=True):
    return xid, (struct.pack('!cBQ', b'M', int(transactional), 11) + PREFIX + b'\0'
                 + struct.pack('!I', len(token)) + token)


def commit(xid, end=30):
    return xid, struct.pack('!cBQQQ', b'C', 0, end - 1, end, 0)


class BoundaryTests(unittest.TestCase):
    def test_uses_matching_marker_commit_end(self):
        earlier = [begin(9), message(9, b'unrelated'), commit(9, 20)]
        matching = [begin(10), message(10), commit(10)]
        later = [begin(11), message(11, b'later'), commit(11, 40)]
        self.assertEqual(boundary(earlier + matching + later, TOKEN), (10, 29, 30))

    def test_rejects_missing_or_uncommitted_match(self):
        for records in ([begin(9), message(9, b'unrelated'), commit(9)],
                        [begin(9), message(9)], [message(9, transactional=False)]):
            with self.subTest(records=records), self.assertRaises(ValueError):
                boundary(records, TOKEN)

    def test_rejects_repeated_wrong_xid_or_malformed_marker(self):
        for records in ([begin(9), message(9), message(9), commit(9)],
                        [begin(9), message(10), commit(9)],
                        [begin(9), message(9), commit(10)],
                        [begin(9), message(9), commit(9), begin(10), message(10), commit(10)],
                        [begin(9), (9, message(9)[1][:-1]), commit(9)]):
            with self.subTest(records=records), self.assertRaises(ValueError):
                boundary(records, TOKEN)


if __name__ == '__main__':
    unittest.main()
