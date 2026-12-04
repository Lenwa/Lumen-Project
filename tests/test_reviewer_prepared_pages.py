"""Crash at the shared checksum write. All models and publications are fixtures."""
import copy
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from tests import test_attention_lifecycle as attention_cases
from tests import test_lifecycle_handoff_finish as handoff_cases
from review_runtime import handoff_module


class PreparedRecoveryTests(unittest.TestCase):
    def interrupt(self, runner, lane, run):
        key = lane + "_prepared_sha256"
        save = runner.save_state
        def cut(state):
            if state.get(key) and state.get(lane + "_inflight"):
                raise OSError("fixture cut before checksum")
            save(state)
        with patch.object(runner, "save_state", cut), self.assertRaisesRegex(OSError, "fixture cut"):
            run()

    def attention(self):
        f = attention_cases.AttentionLifecycleTests()
        f.setup_case()
        self.addCleanup(f.doCleanups)
        model = f.factory.side_effect()
        model.close = lambda: {"closed": True}
        f.factory.side_effect = lambda: model
        self.interrupt(f.runner, "attention", lambda: f.runner.run(f.packet, "today"))
        f.runner.model_factory = Mock(side_effect=AssertionError("second model"))
        return f, Path(f.state["attention_inflight"])

    def test_attention_rejoins_once(self):
        f, folder = self.attention()
        calls = copy.deepcopy(f.state["calls"])
        self.assertFalse(f.saved)
        from pilot import Pilot
        pilot = Pilot.__new__(Pilot)
        pilot.runtime = f.root
        pilot.attention_runner = lambda: f.runner
        pilot.state = dict(f.state, last_error="fixture", attention_publication_error={
            "job":str(folder), "error":"fixture", "status_before":"ready"})
        self.assertTrue(pilot.attention_restart_allowed())
        self.assertNotIn("attention_prepared_sha256", f.state)
        self.assertEqual(f.runner.recover()["status"], "PUBLISHED")
        self.assertEqual(len(f.saved), 1)
        self.assertIsNone(f.runner.recover())
        self.assertEqual(f.state["calls"], calls)
        f.runner.model_factory.assert_not_called()

    def test_attention_inconsistent_evidence_holds(self):
        for change in ("closure", "usage", "publication", "actor", "source", "checksum", "reservation"):
            with self.subTest(change=change):
                f, folder = self.attention()
                if change == "checksum":
                    f.state["attention_prepared_sha256"] = "f" * 64
                elif change == "reservation":
                    next(iter(f.state["review_reservations"].values()))["model_invoked"] = False
                else:
                    names = {"closure":"model-closure", "usage":"usage", "publication":"publication",
                             "actor":"actor-evidence", "source":"source-context"}
                    (folder / (names[change] + ".json")).write_text("{}", encoding="utf-8")
                original = copy.deepcopy(f.state)
                with self.assertRaises((ValueError, KeyError)):
                    f.runner.recover()
                self.assertEqual(original, f.state)
                self.assertFalse(f.saved)
                f.runner.model_factory.assert_not_called()

    def handoff(self):
        case = handoff_cases.LifecycleDraftTests()
        packet = case.packet()
        output = {"items":[case.item()]}
        receipt = {"turn_id":"native", "usage":handoff_cases.USAGE, "final":{"text":json.dumps(output)}}
        class Model:
            def __call__(self, prompt):
                return output, receipt
            def close(self):
                return {"closed":True}
        state = {"status":"ready", "handoff_prepared_sha256":"earlier-review"}
        def save(value):
            state.clear()
            state.update(copy.deepcopy(value))
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        runner = handoff_module().DraftRunner(Path(tmp.name), lambda:copy.deepcopy(state), save,
            handoff_cases.BUDGET, Model(), Mock(return_value={"phase":"PUBLISHED"}), clock=lambda:1)
        # Ignore the preceding review's checksum; interrupt the write for this job only.
        save_state = runner.save_state
        def cut(value):
            if value.get("handoff_prepared_sha256") not in (None, "earlier-review"):
                raise OSError("fixture cut")
            save_state(value)
        with patch.object(runner, "save_state", cut), self.assertRaisesRegex(OSError, "fixture cut"):
            runner.run(packet, "today")
        runner.model = Mock(side_effect=AssertionError("second model"))
        return runner, state, Path(state["handoff_inflight"])

    def test_handoff_rejoins_once(self):
        runner, state, path = self.handoff()
        self.assertEqual(runner.recover()["status"], "PUBLISHED")
        self.assertIsNone(runner.recover())
        runner.publish.assert_called_once()
        runner.model.assert_not_called()
        self.assertEqual(state["calls"], {"today":1})

    def test_handoff_changed_evidence_holds(self):
        for change in ("closure", "usage", "draft", "source", "native", "checkpoint", "checksum"):
            with self.subTest(change=change):
                runner, state, path = self.handoff()
                job = runner._read(path)
                if change == "closure": job.pop("model_closure")
                if change == "usage": job["result"]["usage"] = []
                if change == "draft":
                    job["result"]["handoff"]["summary"] = job["handoff"]["summary"] = "changed"
                if change == "source": job["source_packet"]["records"][0]["text"] = "changed"
                if change == "native": job["call_receipts"][0]["final"]["text"] = "{}"
                if change == "checkpoint": job["call_checkpoint"]["prompt_sha256"] = "f" * 64
                if change == "checksum": state["handoff_prepared_sha256"] = "f" * 64
                runner._write(path, job)
                original = copy.deepcopy(state)
                with self.assertRaises((ValueError, KeyError)):
                    runner.recover()
                self.assertEqual(state, original)
                runner.publish.assert_not_called()
                runner.model.assert_not_called()


class ReviewerPageTests(unittest.TestCase):
    def test_focused_reader_delivers_contiguous_unicode_windows(self):
        from tests.test_focused_discovery_review import ReviewerIntegrationTests
        case = ReviewerIntegrationTests()
        self.addCleanup(case.doCleanups)
        body = "\U0001f30a" * 16000
        h, _, original = case.fixture(body=body)
        def request(offset):
            return {"action":{"kind":"READ_SOURCE", "target":{
                "identifier":original["note_id"], "revision":1, "offset":offset}}}
        h.outputs = [request(6000), request(9000), case.final("defer")]
        h.p.review("t1")
        windows = h.p.state["discovery"]["active"]["retained_windows"]
        spans = {w["span_id"] for w in windows if w["object_id"] == original["note_id"]}
        self.assertTrue({"characters:6000:9000", "characters:9000:12000"} <= spans)

    def test_linked_unicode_pages_retain_the_cursor_and_include_node_bytes(self):
        from pilot import Pilot
        pilot = Pilot.__new__(Pilot)
        text = "\U0001f30a" * 9600
        def reader(offset, size):
            end = min(len(text), offset + size)
            ref = {"kind":"NOTE", "object_id":"A", "revision":2, "span_id":f"characters:{offset}:{end}"}
            return {"records":[{"text":text[offset:end],"ref":ref}], "next_offset":end}
        result = []
        offset = 0
        while offset < len(text):
            page = pilot.review_source_page(reader, offset, 6000)
            self.assertLessEqual(len(json.dumps(page,ensure_ascii=False).encode()), 24000)
            self.assertEqual(page["encounter_nodes"][0]["source_ref"], page["records"][0]["ref"])
            end = page["next_offset"]
            self.assertGreater(end, offset)
            self.assertEqual(page["records"][0]["ref"]["span_id"], f"characters:{offset}:{end}")
            result.append(page["records"][0]["text"])
            offset = end
        self.assertEqual("".join(result), text)
