"""Regression tests for SlurmSeasStatsCollector.

Run with: python3 -m unittest test_slurm_seas_stats_collector
(requires prometheus_client, see requirements.txt; squeue/showq are mocked)
"""

import io
import unittest
from unittest import mock

import slurm_seas_stats_collector as seas_module


class FakeProc:
    def __init__(self, text):
        self.stdout = io.StringIO(text)


def collect_fields(squeue_output):
    # collect() runs squeue once, then showq for seas_compute/seas_gpu.
    procs = [FakeProc(squeue_output), FakeProc(""), FakeProc("")]
    with mock.patch.object(seas_module.subprocess, "Popen", side_effect=procs):
        families = list(seas_module.SlurmSeasStatsCollector().collect())
    return {s.labels["field"]: s.value for s in families[0].samples}


class TestSlurmSeasStatsCollector(unittest.TestCase):
    def test_empty_queue_reports_zeros_instead_of_dividing_by_zero(self):
        fields = collect_fields("")
        self.assertEqual(fields["restartave"], 0.0)
        self.assertEqual(fields["pendingave"], 0.0)
        self.assertEqual(fields["totseasjobs"], 0)
        self.assertEqual(fields["seaspartjobs"], 0)

    def test_blank_lines_are_skipped(self):
        fields = collect_fields("\n2 100 seas_compute\n\n")
        self.assertEqual(fields["totseasjobs"], 1)
        self.assertEqual(fields["restartave"], 2.0)
        self.assertEqual(fields["pendingave"], 100.0)

    def test_averages_over_jobs_unchanged(self):
        fields = collect_fields("2 100 seas_compute\n0 50 other\n")
        self.assertEqual(fields["restartave"], 1.0)
        self.assertEqual(fields["pendingave"], 75.0)
        self.assertEqual(fields["totseasjobs"], 2)
        self.assertEqual(fields["seaspartjobs"], 1)


if __name__ == "__main__":
    unittest.main()
