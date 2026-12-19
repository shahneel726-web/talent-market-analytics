import unittest
from sync_to_neon import plan_shards, ATS_MAX_ROWS, ATS_HARD_BYTES, ATS_SOFT_BYTES


class ShardPlanningTests(unittest.TestCase):
    def test_existing_id_is_pinned_and_new_rows_use_room(self):
        stats = {9: {"rows": ATS_MAX_ROWS, "bytes": 700_000_000},
                 10: {"rows": 0, "bytes": 8_000_000},
                 11: {"rows": 0, "bytes": 8_000_000}}
        assignments, counts = plan_shards(["existing", "a", "b"], {"existing": 9}, stats)
        self.assertEqual(assignments["existing"], 9)
        self.assertEqual(set((assignments["a"], assignments["b"])), {10, 11})
        self.assertEqual(counts, {9: 0, 10: 1, 11: 1})

    def test_empty_database_baseline_is_not_charged_per_job(self):
        ids = [f"id-{i}" for i in range(4000)]
        assigned, counts = plan_shards(ids, {}, {10: {"rows": 1, "bytes": 8_000_000}})
        self.assertEqual(len(assigned), 4000)
        self.assertEqual(counts[10], 4000)

    def test_full_projects_fail_without_assigning_new_jobs(self):
        with self.assertRaisesRegex(RuntimeError, "storage budgets"):
            plan_shards(["new"], {}, {9: {"rows": 100, "bytes": ATS_SOFT_BYTES}})

    def test_existing_project_over_hard_limit_fails(self):
        with self.assertRaisesRegex(RuntimeError, "hard storage limit"):
            plan_shards(["existing"], {"existing": 9},
                        {9: {"rows": 10, "bytes": ATS_HARD_BYTES}})


if __name__ == "__main__":
    unittest.main()
