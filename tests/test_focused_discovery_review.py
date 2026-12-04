"""Focused review source custody and integration; disposable Workspace only."""
import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT/'tests'), str(ROOT/'tools/conversational-cues'), str(ROOT/'tools/continuation-checker')]


class SourcePreparationTests(unittest.TestCase):
    def setUp(self):
        from lumen_core.workspace_store import WorkspaceStore
        from association_store import note_reference
        from discovery_intake import discovery_packet, next_discovery
        self.tmp = tempfile.TemporaryDirectory(dir=ROOT/'scripts')
        self.addCleanup(self.tmp.cleanup)
        self.ws = WorkspaceStore.initialize(Path(self.tmp.name)/'workspace.db')
        self.original = self.ws.create('Original claim. Later correction: this was not a general repair.', 'Operator', note_type='reflection')
        self.route = note_reference(dict(store_id=self.ws.store_id, kind='NOTE', object_id=self.original['note_id'], revision=1, content_sha256=self.original['content_sha256']), 'Attributed original and correction.')
        self.note = self.ws.create('ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nA tentative connection.', 'Reviewer', note_type='interpretation', references=[self.route])
        self.packet = discovery_packet(self.ws, next_discovery(self.ws))

    def api(self):
        import focused_discovery
        return focused_discovery

    def test_linked_source_is_verified_exact_text_with_revision_and_qualification(self):
        result = self.api().prepare_sources(self.ws, self.packet)
        self.assertEqual(result['records'][0]['text'], self.original['body'])
        self.assertEqual(result['records'][0]['ref']['content_sha256'], self.original['content_sha256'])
        self.assertTrue(result['records'][0]['source_complete'])
        self.assertIn('not independent', result['qualification'])
        self.assertEqual(result['gaps'], [])

    def test_bad_or_incomplete_pin_is_a_visible_gap_and_not_evidence(self):
        for changes in ({'target_sha256': '0'*64}, {'target_revision': None}, {'target_sha256': None}):
            packet = copy.deepcopy(self.packet)
            packet['references'][1].update(changes)
            result = self.api().prepare_sources(self.ws, packet)
            self.assertEqual(result['records'], [])
            self.assertTrue(result['gaps'])

    def test_conflicting_pins_are_not_arbitrarily_chosen(self):
        packet = copy.deepcopy(self.packet)
        packet['references'].append(dict(self.route, target_sha256='0'*64))
        result = self.api().prepare_sources(self.ws, packet)
        self.assertEqual(result['records'], [])
        self.assertIn('CONFLICT', json.dumps(result['gaps']))

    def test_retained_window_is_reopened_at_exact_offset_and_not_trusted_prose(self):
        packet = copy.deepcopy(self.packet)
        ref = dict(self.packet['source']['ref'], object_id=self.original['note_id'], content_sha256=self.original['content_sha256'], span_id='characters:16:33')
        packet['source']['retained_windows'] = [ref]
        result = self.api().prepare_sources(self.ws, packet)
        window = next(r for r in result['records'] if r['ref']['span_id']=='characters:16:33')
        self.assertEqual(window['text'], self.original['body'][16:33])
        packet['source']['retained_windows'][0]['object_id'] = 'N-unlinked'
        result = self.api().prepare_sources(self.ws, packet)
        self.assertTrue(any('UNLINKED' in str(g) for g in result['gaps']))

    def test_unicode_budget_never_silently_omits_linked_sources(self):
        n = self.ws.create('🎵'*15000, 'Reviewer', note_type='interpretation')
        packet = copy.deepcopy(self.packet)
        packet['references'].append(dict(self.route, target_id=n['note_id'], target_sha256=n['content_sha256']))
        result = self.api().prepare_sources(self.ws, packet, max_bytes=4000)
        self.assertLessEqual(len(json.dumps(result, ensure_ascii=False).encode()), 4000)
        self.assertTrue(result['gaps'] or any(not r['source_complete'] for r in result['records']))
        self.assertGreaterEqual(len(result['records'])+len(result['gaps']), 2)

    def test_arbitrary_cached_window_cannot_grant_a_source_route(self):
        packet = copy.deepcopy(self.packet)
        packet['source']['retained_windows'] = [dict(self.packet['source']['ref'], object_id='N-unregistered', span_id='characters:0:20')]
        result = self.api().prepare_sources(self.ws, packet)
        self.assertFalse(any(r['ref']['object_id']=='N-unregistered' for r in result['records']))
        self.assertTrue(result['gaps'])

    def test_fifth_linked_source_retains_authority_beyond_opening_selection(self):
        packet = copy.deepcopy(self.packet)
        for i in range(4):
            n = self.ws.create('Additional source '+str(i), 'Reviewer', note_type='interpretation')
            packet['references'].append(dict(self.route, target_id=n['note_id'], target_sha256=n['content_sha256']))
        ref = dict(store_id=self.ws.store_id, kind='NOTE', object_id=n['note_id'], revision=1, content_sha256=n['content_sha256'], span_id='characters:0:19')
        packet['source']['retained_windows'] = [ref]
        result = self.api().prepare_sources(self.ws, packet)
        self.assertTrue(any(r['ref']['object_id']==n['note_id'] for r in result['records']))

    def test_retained_child_requires_reverified_parent_route_chain(self):
        from association_store import note_reference
        from discovery_intake import discovery_packet, next_discovery
        child = self.ws.create('A linked later correction.', 'Operator', note_type='reflection')
        child_ref = dict(store_id=self.ws.store_id, kind='NOTE', object_id=child['note_id'], revision=1, content_sha256=child['content_sha256'])
        parent = self.ws.create('Parent of later correction.', 'Reviewer', note_type='interpretation', references=[note_reference(child_ref, 'Later correction.')])
        parent_ref = dict(store_id=self.ws.store_id, kind='NOTE', object_id=parent['note_id'], revision=1, content_sha256=parent['content_sha256'])
        candidate = self.ws.create('ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nFollow this lineage.', 'Reviewer', note_type='interpretation', references=[note_reference(parent_ref, 'Entry point.')])
        self.ws.delete(self.note['note_id'], 1, 'Operator')
        packet = discovery_packet(self.ws, next_discovery(self.ws))
        packet['source']['retained_windows'] = [dict(child_ref, span_id='characters:0:26', via=[parent_ref])]
        result = self.api().prepare_sources(self.ws, packet)
        self.assertTrue(any(r['ref']['object_id']==child['note_id'] for r in result['records']))
        packet['source']['retained_windows'][0]['via'][0]['content_sha256'] = '0'*64
        result = self.api().prepare_sources(self.ws, packet)
        self.assertFalse(any(r['ref']['object_id']==child['note_id'] for r in result['records']))


class ReviewerIntegrationTests(unittest.TestCase):
    def fixture(self, *, focused=True, body='A measured correction deserves a careful connection.'):
        from test_growing_cue_pilot import GrowingCuePilotTests
        from association_store import note_reference
        h = GrowingCuePilotTests()
        h.setUp()
        self.addCleanup(h.doCleanups)
        h.p.c.update(discovery_review={'enabled':True, 'focused':focused}, web_review={'enabled':False}, reviews_per_day=12)
        original = h.ws.create(body, 'Operator', note_type='reflection')
        route = note_reference(dict(store_id=h.ws.store_id, kind='NOTE', object_id=original['note_id'], revision=1, content_sha256=original['content_sha256']), 'Original, qualified result.')
        candidate = h.ws.create('ARI_WEB_CONNECTIONS / PENDING_WEB_REVIEW\nA tentative bridge to the measured correction.', 'Reviewer', note_type='interpretation', references=[route])
        class Model:
            thread = 'isolated-focused-fixture'
            def answer(self, prompt):
                h.prompts.append(prompt)
                return h.outputs.pop(0), {}
            def close(self):
                pass
        from unittest.mock import patch
        patcher = patch.object(h.mod, 'NativeModel', Model)
        patcher.start()
        self.addCleanup(patcher.stop)
        return h, candidate, original

    def final(self, disposition='reviewed'):
        return dict(action=None, association=None, selected_ids=[], public_note='A bounded review.', discovery_outcome=dict(disposition=disposition, reason='No warranted extra relationship yet.', question='What does the later correction establish?'))

    def test_default_keeps_broad_history_and_does_not_prepare_linked_text(self):
        h, candidate, original = self.fixture(focused=False)
        h.outputs = [self.final()]
        h.p.review('t1')
        self.assertIn('Old encounter', h.prompts[0])
        self.assertNotIn(original['body'], h.prompts[0])
        self.assertIn('history_coverage', h.p.state)

    def test_focused_exposes_pinned_links_not_broad_history_or_selection_and_can_publish(self):
        h, candidate, original = self.fixture()
        from context_sources import source_record
        row = source_record(candidate, h.ws.store_id)
        a = h.association()
        a.update(endpoints=[], related_ids=[], evidence=[dict(ref=row['ref'], quote='A tentative bridge to the measured correction.')])
        h.mod.retained_history_page.reset_mock()
        old = {'generation':0, 'cues':[{'id':'A-old'}]}
        h.mod.atomic_json(h.root/'current.json', old)
        before = (h.root/'current.json').read_bytes()
        h.outputs = [dict(self.final(), association=a)]
        h.p.review('t1')
        prompt = h.prompts[0]
        self.assertIn('FOCUSED DISCOVERY REVIEW', prompt)
        self.assertIn(original['body'], prompt)
        self.assertNotIn('Old encounter', prompt)
        self.assertNotIn('A fictional musician keeps trying.', prompt)
        self.assertFalse(h.mod.retained_history_page.called)
        self.assertNotIn('history_coverage', h.p.state)
        self.assertEqual(before, (h.root/'current.json').read_bytes())
        receipt = json.loads((h.root/'jobs/job-001/receipt.json').read_text())
        self.assertEqual(receipt['discovery']['disposition'], 'PUBLISHED_ASSOCIATION')
        self.assertEqual(receipt['review_mode'], 'focused_discovery')

    def test_hidden_controller_evidence_cannot_support_a_focused_proposal(self):
        h, candidate, original = self.fixture()
        from context_sources import source_record
        hidden = h.ws.create('Hidden controller statement.', 'Reviewer', note_type='interpretation')
        row = source_record(hidden, h.ws.store_id)
        call = h.p.research.call
        def research(name, args):
            result = call(name, args)
            if args.get('mode') == 'resume':
                result['packet_text'] = 'END TASK\n'+json.dumps({'evidence':[row]})
            return result
        h.p.research.call = research
        a = h.association()
        a.update(endpoints=[], related_ids=[], evidence=[dict(ref=row['ref'], quote=hidden['body'])])
        h.outputs = [dict(self.final(), association=a)]
        h.p.review('t1')
        self.assertNotIn(hidden['body'], h.prompts[0])
        receipt = json.loads((h.root/'jobs/job-001/receipt.json').read_text())
        self.assertEqual(receipt['proposal_rejection']['reason'], 'UNVERIFIED_SOURCE_QUOTE')

    def test_focus_alternates_with_broad_work_without_consuming_pending_discovery(self):
        h, candidate, original = self.fixture()
        for turn in ('t1', 't2', 't3'):
            h.outputs = [self.final('defer')]
            h.p.review(turn)
        self.assertIn('FOCUSED DISCOVERY REVIEW', h.prompts[0])
        self.assertIn('Old encounter', h.prompts[1])
        self.assertNotIn(candidate['note_id'], h.prompts[1])
        self.assertIn('FOCUSED DISCOVERY REVIEW', h.prompts[2])
        middle = json.loads((h.root/'jobs/job-002/receipt.json').read_text())
        self.assertIsNone(middle['discovery'])

    def test_deferred_opened_window_is_redelivered_from_fresh_verified_source(self):
        h, candidate, original = self.fixture(body='Opening page. '*700+'Later corrective passage. '*700)
        h.outputs = [dict(action=dict(kind='READ_SOURCE', target=dict(identifier=original['note_id'], revision=1, offset=6000))), self.final('defer')]
        h.p.review('t1')
        retained = h.p.state['discovery']['active']['retained_windows']
        self.assertTrue(any(r['span_id']=='characters:6000:12000' for r in retained))
        h.p.state['last_growth_review_mode'] = 'broad'
        h.outputs = [self.final()]
        h.p.review('t2')
        self.assertIn('characters:6000:12000', h.prompts[-1])

    def test_focused_search_action_is_rejected_without_executing_controller_search(self):
        h, candidate, original = self.fixture()
        h.outputs = [dict(action=dict(kind='SEARCH', target='unrelated', mode='TEXT'))]
        h.p.review('t1')
        self.assertFalse(any(a.get('action', {}).get('kind')=='SEARCH' for _,a in h.p.research.calls))
        receipt = json.loads((h.root/'jobs/job-001/receipt.json').read_text())
        self.assertEqual(receipt['discovery']['disposition'], 'PROPOSAL_REJECTED')
        self.assertEqual(receipt['proposal_rejection']['reason'], 'REVIEW_ACTION_LIMIT')

    def test_prepared_recovery_keeps_focused_mode_and_does_not_replay_model(self):
        h, candidate, original = self.fixture()
        h.outputs = [self.final()]
        call = h.p.research.call
        def interrupt(name, args):
            if args.get('action', {}).get('kind') == 'HOLD':
                raise OSError('prepared interruption')
            return call(name, args)
        h.p.research.call = interrupt
        with self.assertRaises(OSError):
            h.p.review('t1')
        self.assertNotIn('last_growth_review_mode', h.p.state)
        h.p.research.call = call
        h.p.publish(h.root/'jobs/job-001')
        self.assertEqual(h.p.state['last_growth_review_mode'], 'focused_discovery')
        self.assertEqual(len(h.prompts), 1)

    def test_focused_reply_cannot_select_cues_or_schedule_a_followup(self):
        for extra in (dict(selected_ids=['NEW']), dict(follow_up={'association_id':'NEW'})):
            with self.subTest(extra=extra):
                h, candidate, original = self.fixture()
                h.outputs = [dict(self.final(), **extra)]
                h.p.review('t1')
                receipt = json.loads((h.root/'jobs/job-001/receipt.json').read_text())
                self.assertEqual(receipt['proposal_rejection']['reason'], 'FOCUSED_SELECTION_OR_SCHEDULING')
                self.assertNotIn('history_coverage', h.p.state)

    def test_reserved_web_audit_remains_separate_from_focused_growth(self):
        h, candidate, original = self.fixture()
        base, association, entry = h.audit_seed()
        h.outputs = [dict(action=None, web_check=dict(id='A1', target_ref=entry['ref'], disposition='retain', reason='No warranted change in this bounded check.', evidence=[dict(ref=entry['ref'], quote=association['cue'])]))]
        h.p.review('t1')
        self.assertTrue('WEB REVIEW' in h.prompts[0])
        self.assertFalse('FOCUSED DISCOVERY REVIEW' in h.prompts[0])
        self.assertNotIn('discovery', h.p.state)

    def test_interactive_read_cannot_bypass_missing_digest_pin(self):
        h, candidate, original = self.fixture()
        # WorkspaceStore normally fills local pins. Exercise an incomplete
        # legacy/navigation packet at the intake boundary, not a forged DB row.
        import discovery_intake
        real_packet = discovery_intake.discovery_packet
        def legacy_packet(*args, **kwargs):
            packet = real_packet(*args, **kwargs)
            for route in packet['references']:
                if route.get('target_id')==original['note_id']:
                    route['target_sha256'] = None
            return packet
        from context_sources import source_record
        row = source_record(original, h.ws.store_id)
        a = h.association()
        a.update(endpoints=[], related_ids=[], evidence=[dict(ref=row['ref'], quote=original['body'])])
        h.outputs = [dict(action=dict(kind='READ_SOURCE', target=dict(identifier=original['note_id'], revision=1))), dict(self.final(), association=a)]
        from unittest.mock import patch
        with patch.object(discovery_intake, 'discovery_packet', side_effect=legacy_packet):
            h.p.review('t1')
        receipt = json.loads((h.root/'jobs/job-001/receipt.json').read_text())
        self.assertEqual(receipt['proposal_rejection']['reason'], 'UNVERIFIED_SOURCE_QUOTE')
        self.assertTrue('SOURCE_PIN_INCOMPLETE' in h.prompts[1])

    def test_opened_child_chain_survives_deferral_and_allows_the_next_window(self):
        h, candidate, original = self.fixture()
        from association_store import note_reference
        child = h.ws.create('Later corrective evidence. '*600, 'Operator', note_type='reflection')
        child_ref = dict(store_id=h.ws.store_id, kind='NOTE', object_id=child['note_id'], revision=1, content_sha256=child['content_sha256'])
        parent = h.ws.create('Follow the later correction.', 'Reviewer', note_type='interpretation', references=[note_reference(child_ref, 'Later evidence.')])
        parent_ref = dict(store_id=h.ws.store_id, kind='NOTE', object_id=parent['note_id'], revision=1, content_sha256=parent['content_sha256'])
        h.ws.update(candidate['note_id'], 1, 'Reviewer', references=[note_reference(parent_ref, 'Original entry point.')])
        h.outputs = [dict(action=dict(kind='READ_SOURCE', target=dict(identifier=parent['note_id'], revision=1))),
                     dict(action=dict(kind='READ_SOURCE', target=dict(identifier=child['note_id'], revision=1))), self.final('defer')]
        h.p.review('t1')
        saved = next(r for r in h.p.state['discovery']['active']['retained_windows'] if r['object_id']==child['note_id'])
        self.assertEqual(saved['via'], [parent_ref])
        h.p.state['last_growth_review_mode'] = 'broad'
        h.outputs = [dict(action=dict(kind='READ_SOURCE', target=dict(identifier=child['note_id'], revision=1, offset=6000))), self.final()]
        h.p.review('t2')
        self.assertTrue(child['note_id'] in h.prompts[3])
        self.assertTrue('characters:6000:12000' in h.prompts[4])


if __name__ == '__main__':
    unittest.main()
