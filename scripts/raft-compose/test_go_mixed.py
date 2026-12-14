import unittest

from go_fixed import local_paths
from placement import graph_keys


class LocalLinksTest(unittest.TestCase):
    def test_only_complete_local_labeled_path_is_evidence(self):
        fixture = [(8, 1, "links", 11, 8, 2), (8, 1, "links", 12, 7, 1),
                   (8, 1, "ignores", 15, 8, 2)]
        keys = {bytes.fromhex(k) for k in graph_keys(8, [(8, 1), (8, 2)], fixture)}
        self.assertEqual(local_paths(keys), [["v8/1", "e8/11", "v8/2"]])
        reverse, = [k for k in keys if b"/in/" in k and b"/links/" in k]
        self.assertEqual(local_paths(keys - {reverse}), [])
