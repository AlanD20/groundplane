import argparse
import contextlib
import io
import json
import unittest
from unittest import mock

import witness


class RecoveryWitnessTest(unittest.TestCase):
    def test_write_success_requires_transaction_identity(self):
        expected = witness.marker("fixture-1")
        self.assertFalse(witness.valid_write_acknowledgement(200, expected, expected))
        receipt = {**expected, "database": "app", "primary": "candidate"}
        self.assertTrue(witness.valid_write_acknowledgement(200, receipt, expected))
        self.assertFalse(witness.valid_write_acknowledgement(503, receipt, expected))

    def test_cutover_requires_writes_sent_after_the_window(self):
        records = [
            {"primary": "original", "sent_at": 10, "finished_at": 11},
            {"primary": "original", "sent_at": 12, "finished_at": 16},
        ]
        with self.assertRaisesRegex(ValueError, "do not bracket"):
            witness.acknowledgement_window(records, (12, 15), "original", "candidate")
        records.append({"primary": "original", "sent_at": 17, "finished_at": 18})
        with self.assertRaisesRegex(ValueError, "after cutover"):
            witness.acknowledgement_window(records, (12, 15), "original", "candidate")
        records[-1]["primary"] = "candidate"
        self.assertEqual(witness.acknowledgement_window(records, (12, 15), "original", "candidate"), [11, 16, 18])

    def test_only_restored_old_primary_writes_are_rewound(self):
        for database, rewind in (("app", True), ("reporting", False)):
            with self.subTest(database=database):
                url = "http://qa/" + database
                records = [
                    {**witness.marker("old-marker"), "url": url, "database": database,
                     "primary": "original", "sent_at": 10, "finished_at": 11, "status": 200, "acknowledged": True},
                    {**witness.marker("new-marker"), "url": url, "database": database,
                     "primary": "candidate", "sent_at": 17, "finished_at": 18, "status": 200, "acknowledged": True},
                ]
                args = argparse.Namespace(
                    url=url, same_primary_as=None, different_primary_from="original", present=[], absent=[],
                    rewind_acknowledged=rewind, cover_window=(12, 15), ack_log="fixture.jsonl", min_acks=2,
                    max_ack_gap_seconds=None,
                )
                output = io.StringIO()
                read_log = mock.mock_open(read_data="\n".join(json.dumps(record) for record in records))
                with mock.patch("builtins.open", read_log), mock.patch.object(
                    witness, "inspect", return_value={"database": database, "primary": "candidate"}
                ), mock.patch.object(witness, "read") as read, contextlib.redirect_stdout(output):
                    witness.verify(args)
                if rewind:
                    self.assertEqual(read.call_args_list, [
                        mock.call(url, witness.marker("new-marker")),
                        mock.call(url, witness.marker("old-marker"), present=False),
                    ])
                else:
                    self.assertEqual(read.call_args_list, [
                        mock.call(url, witness.marker("old-marker")),
                        mock.call(url, witness.marker("new-marker")),
                    ])
                result = json.loads(output.getvalue())
                self.assertEqual(result["acknowledgements_by_primary"], {"original": 1, "candidate": 1})
                self.assertEqual(result["rewound_acknowledgements"], int(rewind))

    def test_ack_gap_budget_checks_only_the_bracketed_cutover(self):
        url = "http://qa/reporting"
        records = [
            {**witness.marker(f"marker-{index}"), "url": url, "database": "reporting", "status": 200,
             "acknowledged": True, "primary": primary, "sent_at": finished - 1, "finished_at": finished}
            for index, (primary, finished) in enumerate((("original", 2), ("original", 11),
                                                          ("candidate", 18), ("candidate", 40)))
        ]
        args = argparse.Namespace(
            url=url, same_primary_as=None, different_primary_from="original", present=[], absent=[],
            rewind_acknowledged=False, cover_window=(12, 15), ack_log="fixture.jsonl", min_acks=2,
            max_ack_gap_seconds=7,
        )
        read_log = mock.mock_open(read_data="\n".join(json.dumps(record) for record in records))
        output = io.StringIO()
        with mock.patch("builtins.open", read_log), mock.patch.object(
            witness, "inspect", return_value={"database": "reporting", "primary": "candidate"}
        ), mock.patch.object(witness, "read"), contextlib.redirect_stdout(output):
            witness.verify(args)
            self.assertEqual(json.loads(output.getvalue())["max_ack_gap_seconds"], 7)
            args.max_ack_gap_seconds = 6.5
            with self.assertRaisesRegex(ValueError, "7s exceeded the approved 6.5s"):
                witness.verify(args)

    def test_ack_gap_budget_cannot_pass_without_a_measurable_interval(self):
        url = "http://qa/reporting"
        record = {
            **witness.marker("marker-1"), "url": url, "database": "reporting", "primary": "candidate",
            "sent_at": 17, "finished_at": 18, "status": 200, "acknowledged": True,
        }
        args = argparse.Namespace(
            url=url, same_primary_as=None, different_primary_from=None, present=[], absent=[],
            rewind_acknowledged=False, cover_window=None, ack_log=None, min_acks=1, max_ack_gap_seconds=5,
        )
        with self.assertRaisesRegex(ValueError, "requires an acknowledgement log"):
            witness.verify(args)
        args.ack_log = "fixture.jsonl"
        with mock.patch("builtins.open", mock.mock_open(read_data=json.dumps(record))), mock.patch.object(
            witness, "inspect", return_value={"database": "reporting", "primary": "candidate"}
        ), self.assertRaisesRegex(ValueError, "requires at least two acknowledgements"):
            witness.verify(args)

    def test_log_cannot_attribute_write_to_another_database(self):
        record = {
            **witness.marker("marker-1"), "url": "http://qa/app", "database": "reporting",
            "primary": "candidate", "sent_at": 17, "finished_at": 18, "status": 200, "acknowledged": True,
        }
        with mock.patch("builtins.open", mock.mock_open(read_data=json.dumps(record))), self.assertRaisesRegex(
            ValueError, "unexpected database"
        ):
            witness.acknowledgements("fixture.jsonl", "http://qa/app", "app")
