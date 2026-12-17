import contextlib
import io
import runpy
import sys
import traceback
import types
import unittest
from pathlib import Path
from unittest.mock import patch

from filtering import filter_jobs_for_client
from tests.test_matching_policy import client, job


ROOT = Path(__file__).resolve().parents[1]
SECRET_ID = "SYNTHETIC-PRIVATE-CLIENT"


def module(name, **attributes):
    stub = types.ModuleType(name)
    for key, value in attributes.items():
        setattr(stub, key, value)
    return stub


class PrivacyLogTests(unittest.TestCase):
    def test_scheduler_keeps_queue_id_out_of_logs_and_description(self):
        enqueued = []
        db_calls = []

        class Queue:
            def __init__(self, *args, **kwargs):
                pass

            def enqueue(self, *args, **kwargs):
                enqueued.append((args, kwargs))

        class Redis:
            @staticmethod
            def from_url(url):
                return object()

        stubs = {
            "redis": module("redis", Redis=Redis),
            "rq": module("rq", Queue=Queue),
            "config": module("config", REDIS_URL="redis://test"),
            "api_client": module("api_client", get_active_clients=lambda: [SECRET_ID]),
            "worker": module("worker", process_client=lambda client_id: None),
            "database": module("database", init_db=lambda: db_calls.append(True)),
        }
        with patch.dict(sys.modules, stubs):
            scheduler = runpy.run_path(str(ROOT / "scheduler.py"))
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                scheduler["run_scheduler"]()

        self.assertEqual(enqueued[0][0][1], SECRET_ID)
        self.assertEqual(db_calls, [])
        self.assertNotIn(SECRET_ID, output.getvalue())
        self.assertNotIn(SECRET_ID, enqueued[0][1]["description"])

    def test_filter_stats_do_not_print_client_id(self):
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            accepted = filter_jobs_for_client([job()], client(applywizz_id=SECRET_ID))

        self.assertEqual(len(accepted), 1)
        self.assertNotIn(SECRET_ID, output.getvalue())

    def test_worker_failure_hides_client_details_in_traceback(self):
        def fail_details(client_id):
            raise ValueError(f"{client_id}: private-email@example.test")

        stubs = {
            "config": module("config", REDIS_URL="", TEST_CLIENT_IDS=""),
            "api_client": module(
                "api_client", get_active_clients=lambda: [],
                get_client_details=fail_details,
                extract_client_requirements=lambda details: {},
                get_job_roles=lambda: {},
            ),
            "filtering": module(
                "filtering", filter_jobs_for_client=lambda jobs, requirements: [],
                resolve_allowed_roles=lambda *args: set(),
                extract_job_experience=lambda posting: None,
                clean_role_name=lambda role: role,
            ),
            "dice_search": module("dice_search", get_jobs_from_dice=lambda *args: []),
        }
        with patch.dict(sys.modules, stubs):
            worker = runpy.run_path(str(ROOT / "worker.py"))
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                with self.assertRaises(RuntimeError) as failure:
                    worker["process_client"](SECRET_ID)

        trace = "".join(traceback.format_exception(failure.exception))
        self.assertNotIn(SECRET_ID, output.getvalue() + trace)
        self.assertNotIn("private-email@example.test", output.getvalue() + trace)


if __name__ == "__main__":
    unittest.main()
