import unittest
from rt_data_platform.skew_benchmark import fixture, measure


class SkewBenchmarkTests(unittest.TestCase):
    def test_seeded_distribution_and_conservation(self):
        uniform = fixture()
        skewed = fixture(exponent=1.5)
        self.assertEqual(uniform, fixture())
        self.assertNotEqual(uniform, fixture(seed=9))
        self.assertEqual(len({p['event_id'] for p in skewed}), 3000)
        a, b = measure(uniform), measure(skewed)
        self.assertGreater(b['max_to_mean_partition_load'], a['max_to_mean_partition_load'])
        for result in (a, b):
            self.assertEqual(result['rows'], 3000)
            self.assertEqual(result['cents'], 369000)
            self.assertEqual(sum(result['partition_counts']), 3000)
            self.assertEqual(result['final_lag'], 0)
            self.assertGreater(result['total_seconds'], 0)

    def test_invalid_configuration(self):
        for kwargs in ({'events':0}, {'events':True}, {'tenants':1}, {'exponent':float('nan')}, {'exponent':-1}):
            with self.assertRaises(ValueError):
                fixture(**kwargs)
        for kwargs in ({'partitions':0}, {'batch_size':0}):
            with self.assertRaises(ValueError):
                measure([], **kwargs)
