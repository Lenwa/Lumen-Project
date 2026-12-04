"""Real disposable publication/identity/consumer tests; never live fallback."""
import copy,hashlib,json,tempfile,unittest
from datetime import datetime,timezone
from pathlib import Path
from tests.continuity_fixtures import ROOT,registry,workspace,load,handoff,transcript,turn

NOW='2026-11-01T22:00:00+00:00'

class MembershipTests(unittest.TestCase):
 def setUp(self):
  self.m=load('membership');self.assertIsNotNone(self.m,'M10 membership adapter is absent')
  self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
  self.root=Path(self.tmp.name);self.ws,self.note,self.journal=workspace(self.root)
  self.reg=registry(self.root,self.ws.store_id);self.reg['enabled']=True
  self.sessions=self.root/'sessions';self.sessions.mkdir()
  self.reg['hub_policy']={'schema':'LUMEN-HUB-POLICY-1','enabled':True,'policy_epoch':1,
    'activated_at':'2026-11-01T21:00:00+00:00','source_host_id':'fixture','root':str(self.root),
    'session_root':str(self.sessions),'max_reconcile_members':8,'authorization':'Operator fixture scope',
    'membership_owner':{'principal':'continuity-fixture','chat_id':'talking'}}
  self.policy=self.reg['hub_policy']
  from lumen_core.continuity_store import HandoffCatalog
  self.cat=HandoffCatalog(self.ws,self.note,self.journal,self.root/'runtime',registry=self.reg,
    scope={'principal':'continuity-fixture','chat_id':'talking'})
 def native(self,chat='new-chat',*,birth='2026-11-01T21:30:00+00:00',parent=None,cwd=None,source='vscode'):
  path=self.sessions/('rollout-'+chat+'.jsonl')
  p={'id':chat,'timestamp':birth,'cwd':cwd or str(self.root),'source':source,'originator':'codex_work_desktop','parent_thread_id':parent}
  path.write_text(json.dumps({'type':'session_meta','payload':p})+'\n',encoding='utf-8')
  return path
 def proposal(self,chat='new-chat',**kw):
  path=self.native(chat,**kw)
  return self.m.propose_member(self.policy,{'id':chat,'source_host_id':'fixture','transcript_path':str(path),'in_scope':True},self.m.read_identity(path))
 def compiler(self,cut):
  from lumen_core.continuity_store import reference_cache
  return reference_cache(cut)
 def publish(self,proposal,operation='join-new'):
  return self.cat.publish_membership(proposal,operation,self.compiler)
 def decision(self,chat='new-chat',**kw):return self.m.delivery_decision(self.reg,chat,**kw)
 def test_native_new_identity_enrolls_without_config_ids(self):
  p=self.proposal();self.assertEqual(p['state'],'ACTIVE');r=self.publish(p)
  self.assertEqual(r['phase'],'PUBLISHED');self.assertEqual(self.decision()['status'],'ACTIVE')
  self.assertNotIn('new-chat',self.reg['allowed_receiving_chat_ids'])
  self.assertEqual(len(self.cat.catalog()['membership_entries']),1)
  self.assertEqual(self.cat.catalog()['handoff_count'],0)
 def expand_scope(self):
  self.policy['conversation_scope']={'mode':'all_local_codex','activated_at':'2026-11-01T21:15:00+00:00','authorization':'Operator: all local Codex chats including other projects'}
 def reconcile(self,chat='new-chat'):
  return self.m.reconcile_members(self.reg,{'workspace':str(self.root),'last_success_at':NOW,'threads':{chat:{'id':chat,'in_scope':True}}},self.cat,self.compiler,now=NOW)
 def test_cross_project_member_preserves_cwd_and_returns_public_experience(self):
  self.expand_scope();other=self.root/'other-project'
  p=self.proposal(cwd=str(other));self.assertEqual(p['state'],'ACTIVE')
  self.assertEqual(p['source_binding']['cwd'],str(other))
  self.publish(p);path=Path(p['source_binding']['transcript_path']);turn(path,ident='feedback')
  captured=self.m.capture_completions(self.reg,'new-chat')
  self.assertEqual([x['id'] for x in captured['pending']],['feedback'])
  records=self.m.acquire_member_windows(self.reg,self.decision()['ticket'],['feedback'])
  self.assertEqual([r['ref']['role'] for r in records],['user','assistant'])
  self.assertNotIn('PRIVATE',str(records))
  self.policy.pop('conversation_scope')
  self.assertEqual(self.decision()['status'],'OUT_OF_SCOPE')
 def test_scope_expansion_baselines_older_outside_project_but_keeps_existing_root_cut(self):
  self.expand_scope()
  old=self.proposal(cwd=str(self.root/'other'),birth='2026-11-01T21:10:00+00:00')
  self.assertEqual(old['state'],'ACTIVE');self.assertEqual(old['activation_cut']['status'],'BASELINED_NOT_REVIEWED')
  self.assertGreater(old['activation_cut']['offset'],0)
  ours=self.proposal(birth='2026-11-01T21:10:00+00:00')
  self.assertEqual(ours['activation_cut']['offset'],0)
 def test_all_local_still_refuses_children_unknown_origins_and_relative_cwd(self):
  self.expand_scope()
  for kw in ({'parent':'parent'},{'source':'unknown'},{'cwd':'relative/path'}):
   with self.subTest(kw=kw):self.assertNotEqual(self.proposal(**kw)['state'],'ACTIVE')
 def test_compressed_identity_enrolls_and_can_opt_out_before_join(self):
  import zstandard
  for chat in ('compressed-join','compressed-out'):
   path=self.native(chat);compressed=Path(str(path)+'.zst')
   compressed.write_bytes(zstandard.ZstdCompressor().compress(path.read_bytes()));path.unlink()
  r=self.reconcile('compressed-join');self.assertFalse(r['gaps'],r)
  self.assertEqual(self.decision('compressed-join')['status'],'ACTIVE')
  off=self.m.change_member(self.reg,'compressed-out','opt_out',author='Operator',reason='fixture',now=NOW)
  self.publish(off,'compressed-off');self.reconcile('compressed-out')
  self.assertEqual(self.decision('compressed-out')['status'],'OPTED_OUT')
 def test_duplicate_native_locations_remain_pending(self):
  path=self.native();nested=self.sessions/'duplicate';nested.mkdir();(nested/path.name).write_bytes(path.read_bytes())
  r=self.reconcile();self.assertEqual(r['gaps'][0]['reason'],'IDENTITY_PATH_PENDING')
  self.assertEqual(self.decision()['status'],'HUB_ENROLLMENT_PENDING')
 def test_plain_native_source_wins_over_its_adjacent_compressed_copy(self):
  import zstandard
  path=self.native();Path(str(path)+'.zst').write_bytes(zstandard.ZstdCompressor().compress(path.read_bytes()))
  self.reconcile();self.assertEqual(self.decision()['status'],'ACTIVE')
  self.assertEqual(self.decision()['ticket']['source_binding']['transcript_path'],str(path))
 def test_cross_project_receiver_gets_handoffs_and_optout_still_wins(self):
  self.expand_scope();self.publish(self.proposal(cwd=str(self.root/'other-project')))
  transcript(self.reg);self.cat.registry=copy.deepcopy(self.reg)
  h=handoff();source=load('sources');selection=load('select');coverage=load('coverage')
  def compile_project(cut):
   data=self.cat.materialize(cut);return selection.build_cache(data,coverage.coverage_from({},data,{}),self.reg,datetime.now(timezone.utc))
  self.cat.publish(self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'cross-project-hook'),compile_project)
  regpath=self.root/'registry.json';regpath.write_text(json.dumps(self.reg))
  import importlib.util
  spec=importlib.util.spec_from_file_location('cross_project_hook',ROOT/'scripts/hooks/lumen_handoffs.py');hook=importlib.util.module_from_spec(spec);spec.loader.exec_module(hook)
  request={'registry_path':str(regpath),'session_id':'new-chat','prompt':'harbor','event':'UserPromptSubmit'}
  self.assertEqual(hook.worker(request)['status'],'AVAILABLE')
  self.publish(self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='stop',now=NOW),'outside-off')
  self.reconcile();self.assertEqual(hook.worker(request)['status'],'OPTED_OUT')
 def test_watcher_reads_expanded_policy_and_rejects_malformed_scope(self):
  import sys
  sys.path.insert(0,str(ROOT/'tools/continuation-checker'))
  from checker import all_local_inventory
  directory=self.root/'config';directory.mkdir();path=directory/'continuity-handoffs.json'
  path.write_text(json.dumps(self.reg));self.assertFalse(all_local_inventory(self.root))
  self.expand_scope();path.write_text(json.dumps(self.reg));self.assertTrue(all_local_inventory(self.root))
  self.policy['conversation_scope']['mode']='anything';path.write_text(json.dumps(self.reg))
  with self.assertRaisesRegex(ValueError,'HUB_CONVERSATION_SCOPE'):all_local_inventory(self.root)
 def test_malformed_scope_cannot_authorize_foreground_delivery(self):
  self.expand_scope();self.publish(self.proposal(cwd=str(self.root/'other')))
  for value in (None,[],{'mode':'all_local_codex'},
                {'mode':'all_local_codex','activated_at':'not-a-date','authorization':'Operator'}):
   self.policy['conversation_scope']=value
   self.assertEqual(self.decision()['status'],'INVALID_TICKET')
 def test_large_compressed_old_chat_enrolls_without_reading_its_body(self):
  import zstandard
  from unittest.mock import patch
  from lumen_core import native_source
  path=self.native(birth='2026-10-01T00:00:00+00:00')
  raw=path.read_bytes()+b' '*200000
  Path(str(path)+'.zst').write_bytes(zstandard.ZstdCompressor().compress(raw));path.unlink()
  with patch.object(native_source,'MAX_LOGICAL_BYTES',100000):
   result=self.reconcile()
   self.assertEqual(self.decision()['status'],'ACTIVE');self.assertFalse(result['gaps'],result)
   state=json.loads(self.m.consumer_path(self.reg,'new-chat').read_text())
   self.assertEqual(state['offset'],len(raw));self.assertEqual(state['scan_status'],'AT_RECORDED_END')
   with self.assertRaisesRegex(ValueError,'NATIVE_COMPRESSED_SOURCE_LIMIT'):
    native_source.open_source(Path(str(path)+'.zst'))
 def test_parent_foreign_root_host_and_unknown_origin_refused(self):
  for kw in ({'parent':'agent-parent'},{'cwd':str(self.root/'other')},{'source':'unknown'}):
   with self.subTest(kw=kw):self.assertNotEqual(self.proposal(**kw)['state'],'ACTIVE')
  p=self.proposal();path=p['source_binding']['transcript_path']
  self.assertNotEqual(self.m.propose_member(self.policy,{'id':'new-chat','source_host_id':'foreign','transcript_path':path,'in_scope':True},self.m.read_identity(path))['state'],'ACTIVE')
 def test_missing_birth_and_incomplete_header_pending(self):
  path=self.native(birth=None)
  self.assertEqual(self.m.propose_member(self.policy,{'id':'new-chat','source_host_id':'fixture','transcript_path':str(path),'in_scope':True},self.m.read_identity(path))['state'],'PENDING_IDENTITY')
  path.write_text('{"type":"session_meta"',encoding='utf-8')
  with self.assertRaises(ValueError):self.m.read_identity(path)
 def test_copied_title_and_id_do_not_supply_identity(self):
  path=self.native('different')
  p=self.m.propose_member(self.policy,{'id':'new-chat','name':'Voice','source_host_id':'fixture','transcript_path':str(path),'in_scope':True},self.m.read_identity(path))
  self.assertNotEqual(p['state'],'ACTIVE')
 def test_symlink_alias_is_not_enrolled(self):
  path=self.native();alias=self.sessions/'alias.jsonl'
  try:alias.symlink_to(path)
  except OSError:self.skipTest('Host does not permit disposable symlink creation')
  with self.assertRaises(ValueError):self.m.read_identity(alias)
 def test_duplicate_join_and_exact_recovery_are_idempotent(self):
  p=self.proposal();a=self.publish(p);b=self.publish(p)
  self.assertEqual(a['membership_ref'],b['membership_ref'])
  self.assertEqual(len(self.cat.catalog()['membership_entries']),1)
 def test_different_member_can_publish_after_existing_handoff(self):
  p=self.proposal();self.publish(p)
  r=self.publish(self.proposal('other-chat'),'join-other')
  self.assertEqual(r['phase'],'PUBLISHED');self.assertEqual(self.decision('other-chat')['status'],'ACTIVE')
 def test_optout_survives_disabled_hub_rollback_and_explicit_resume(self):
  self.publish(self.proposal('talking'))
  off=self.m.change_member(self.reg,'talking','opt_out',author='Operator',reason='fixture exclusion',now=NOW)
  self.publish(off,'off-talking');self.assertEqual(self.decision('talking')['status'],'OPTED_OUT')
  self.reg['hub_policy']['enabled']=False
  self.assertEqual(self.decision('talking')['status'],'OPTED_OUT')
  self.reg['hub_policy']['enabled']=True
  self.publish(self.m.change_member(self.reg,'talking','resume',author='Operator',reason='explicit resume',now=NOW),'resume-talking')
  self.assertEqual(self.decision('talking')['status'],'ACTIVE')
 def test_old_active_recovery_does_not_resurrect_after_optout(self):
  p=self.proposal();old=self.publish(p)
  self.publish(self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='stop',now=NOW),'off')
  self.publish(p)
  self.assertEqual(self.decision()['status'],'OPTED_OUT')
 def test_optout_crash_before_ticket_replacement_fails_closed(self):
  self.publish(self.proposal());p=self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='stop',now=NOW)
  original=self.cat._checkpoint
  self.cat._checkpoint=lambda phase:(_ for _ in ()).throw(OSError('crash')) if phase=='MEMBERSHIP_COMMITTED' else None
  with self.assertRaises(OSError):self.publish(p,'off-crash')
  self.assertNotEqual(self.decision()['status'],'ACTIVE')
  self.cat._checkpoint=original;self.publish(p,'off-crash');self.assertEqual(self.decision()['status'],'OPTED_OUT')
 def test_prepared_result_keeps_exact_bytes_when_scope_is_revoked(self):
  self.publish(self.proposal('talking'));transcript(self.reg);path=Path(self.reg['source_chats']['talking']['transcript_path']);turn(path)
  self.cat.registry=copy.deepcopy(self.reg)
  source=load('sources');h=handoff();prepared=self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'prepared-old')
  before=self.cat._path('prepared-old').read_bytes()
  self.publish(self.m.change_member(self.reg,'talking','opt_out',author='Operator',reason='stop',now=NOW),'off-talking')
  with self.assertRaisesRegex(ValueError,'REVOKED_HELD'):self.cat.publish(prepared,self.compiler)
  self.assertEqual(self.cat._path('prepared-old').read_bytes(),before)
 def test_first_completion_before_first_scan_survives_watcher_baseline(self):
  p=self.proposal();path=Path(p['source_binding']['transcript_path']);turn(path,ident='first-new')
  self.publish(p);r=self.m.capture_completions(self.reg,'new-chat')
  self.assertEqual([x['id'] for x in r['pending']],['first-new'])
  again=self.m.capture_completions(self.reg,'new-chat');self.assertEqual(again['pending'],r['pending'])
 def test_existing_chat_has_explicit_unreviewed_activation_baseline(self):
  p=self.proposal(birth='2026-10-01T00:00:00+00:00');path=Path(p['source_binding']['transcript_path']);turn(path,ident='old')
  # Capture the old-chat cut at verification time, then preserve later completions.
  p=self.m.propose_member(self.policy,{'id':'new-chat','source_host_id':'fixture','transcript_path':str(path),'in_scope':True},self.m.read_identity(path))
  self.publish(p);turn(path,ident='after')
  r=self.m.capture_completions(self.reg,'new-chat');self.assertEqual([x['id'] for x in r['pending']],['after'])
  self.assertEqual(r['baseline']['status'],'BASELINED_NOT_REVIEWED')
 def test_partial_turn_and_oversized_compaction_are_not_completions(self):
  p=self.proposal();path=Path(p['source_binding']['transcript_path'])
  with path.open('a',encoding='utf-8') as f:f.write(json.dumps({'type':'compacted','payload':{'text':'x'*200000}})+'\n')
  turn(path,ident='after-compaction');self.publish(p)
  r=self.m.capture_completions(self.reg,'new-chat',max_scan_bytes=32768)
  for _ in range(12):r=self.m.capture_completions(self.reg,'new-chat',max_scan_bytes=32768)
  self.assertEqual([x['id'] for x in r['pending']],['after-compaction'])
 def test_optout_prevents_further_source_acquisition(self):
  self.publish(self.proposal());self.publish(self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='stop',now=NOW),'off')
  with self.assertRaisesRegex(ValueError,'REVOKED_HELD'):self.m.capture_completions(self.reg,'new-chat')
 def test_ticket_size_and_stale_epoch_fail_closed(self):
  self.publish(self.proposal());p=self.m.ticket_path(self.reg,'new-chat')
  self.assertLessEqual(p.stat().st_size,4096)
  t=json.loads(p.read_text());t['member_epoch']+=1;p.write_text(json.dumps(t))
  self.assertNotEqual(self.decision()['status'],'ACTIVE')
 def test_disabled_policy_retains_legacy_scope_only(self):
  self.reg['hub_policy']['enabled']=False
  self.assertEqual(self.decision('talking')['status'],'LEGACY')
  self.assertNotEqual(self.decision('new-chat')['status'],'ACTIVE')
 def test_reconcile_progresses_with_no_model_budget_and_preserves_watcher(self):
  path=self.native();watch={'workspace':str(self.root),'last_success_at':NOW,'threads':{'new-chat':{'id':'new-chat','in_scope':True,'anchor':'first','waiting':[]}}}
  before=copy.deepcopy(watch)
  r=self.m.reconcile_members(self.reg,watch,self.cat,self.compiler,now=NOW)
  self.assertEqual(self.decision()['status'],'ACTIVE');self.assertEqual(watch,before)
  self.assertEqual(r['model_calls'],0)
 def test_membership_and_handoff_share_catalog_without_erasing_either(self):
  transcript(self.reg);self.cat.registry=copy.deepcopy(self.reg);h=handoff()
  source=load('sources');prepared=self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'first-handoff')
  self.cat.publish(prepared,self.compiler);self.publish(self.proposal())
  h['handoff_id']='second-handoff';h['claims'][0]['item_id']='claim-2'
  prepared=self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'second-handoff');self.cat.publish(prepared,self.compiler)
  cut=self.cat.catalog();self.assertEqual(cut['handoff_count'],2);self.assertEqual(len(cut['membership_entries']),1)
 def test_membership_recovers_each_durable_boundary(self):
  original=self.cat._checkpoint
  for n,phase in enumerate(('NOTE_SAVED','CATALOG_CAPTURED','CATALOG_SAVED','MANIFEST_CAPTURED','MANIFEST_SAVED','CACHE_SAVED')):
   with self.subTest(phase=phase):
    p=self.proposal('crash-'+str(n));self.cat._checkpoint=lambda current:(_ for _ in ()).throw(OSError('power loss')) if current==phase else None
    with self.assertRaises(OSError):self.publish(p,'recover-'+str(n))
    self.cat._checkpoint=original;self.publish(p,'recover-'+str(n))
    self.assertEqual(self.decision('crash-'+str(n))['status'],'ACTIVE')
 def test_stale_watcher_does_not_join(self):
  self.native();r=self.m.reconcile_members(self.reg,{'workspace':str(self.root),'last_success_at':'2020-01-01T00:00:00+00:00','threads':{}},self.cat,self.compiler,now=NOW)
  self.assertEqual(r['status'],'WATCHER_PENDING')
 def test_worker_uses_active_ticket_without_editing_receiver_allowlist(self):
  self.publish(self.proposal());transcript(self.reg);self.cat.registry=copy.deepcopy(self.reg)
  h=handoff();source=load('sources')
  selection=load('select');coverage=load('coverage')
  def compile_project(cut):
   data=self.cat.materialize(cut);return selection.build_cache(data,coverage.coverage_from({},data,{}),self.reg,datetime.now(timezone.utc))
  prepared=self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'for-hook');self.cat.publish(prepared,compile_project)
  regpath=self.root/'registry.json';regpath.write_text(json.dumps(self.reg))
  import importlib.util
  spec=importlib.util.spec_from_file_location('fixture_hub_hook',ROOT/'scripts/hooks/lumen_handoffs.py');hook=importlib.util.module_from_spec(spec);spec.loader.exec_module(hook)
  request={'registry_path':str(regpath),'session_id':'new-chat','prompt':'harbor','event':'UserPromptSubmit'}
  result=hook.worker(request);self.assertEqual(result['status'],'AVAILABLE');self.assertEqual(result['chat_id'],'new-chat')
  self.publish(self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='stop',now=NOW),'off-hook')
  self.assertEqual(hook.worker(request)['status'],'OPTED_OUT')
 def test_owner_tick_runs_reconciliation_before_error_or_source_block_gates(self):
  import importlib.util,sys
  sys.path.insert(0,str(ROOT/'tools/conversational-cues'));sys.path.insert(0,str(ROOT/'tools/continuation-checker'))
  spec=importlib.util.spec_from_file_location('fixture_hub_pilot',ROOT/'tools/conversational-cues/pilot.py');p=importlib.util.module_from_spec(spec);spec.loader.exec_module(p)
  seen=[]
  for status in ('error','source_blocked'):
   pilot=p.Pilot.__new__(p.Pilot);pilot.state={'status':status,'last_cleanup_at':9999999999};pilot.enabled=lambda:True;pilot.reconcile_membership=lambda:seen.append(status)
   pilot.tick()
  self.assertEqual(seen,['error','source_blocked'])
 def test_resume_preserves_old_consumer_and_captures_only_new_epoch(self):
  p=self.proposal();path=Path(p['source_binding']['transcript_path']);turn(path,ident='before-optout');self.publish(p)
  old=self.m.capture_completions(self.reg,'new-chat')
  self.publish(self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='stop',now=NOW),'off-resume')
  turn(path,ident='while-out')
  self.publish(self.m.change_member(self.reg,'new-chat','resume',author='Operator',reason='resume',now=NOW),'explicit-resume')
  turn(path,ident='after-resume')
  result=self.m.capture_completions(self.reg,'new-chat')
  self.assertEqual([x['id'] for x in result['pending']],['after-resume'])
  self.assertTrue(list(self.m.consumer_path(self.reg,'new-chat').parent.glob('consumer-epoch-*.json')))
 def test_reconcile_resumes_exact_old_chat_join_after_source_grows(self):
  p=self.proposal(birth='2026-10-01T00:00:00+00:00');path=Path(p['source_binding']['transcript_path'])
  original=self.cat._checkpoint;self.cat._checkpoint=lambda phase:(_ for _ in ()).throw(OSError('crash')) if phase=='MANIFEST_SAVED' else None
  with self.assertRaises(OSError):self.publish(p,'join-before-growth')
  self.cat._checkpoint=original;turn(path,ident='after-captured-cut')
  watch={'workspace':str(self.root),'last_success_at':NOW,'threads':{'new-chat':{'id':'new-chat','in_scope':True}}}
  self.m.reconcile_members(self.reg,watch,self.cat,self.compiler,now=NOW)
  self.assertEqual(self.decision()['status'],'ACTIVE')
  result=self.m.capture_completions(self.reg,'new-chat');self.assertEqual([x['id'] for x in result['pending']],['after-captured-cut'])
 def test_optout_persists_when_hub_policy_is_disabled(self):
  self.publish(self.proposal('talking'));self.publish(self.m.change_member(self.reg,'talking','opt_out',author='Operator',reason='stop',now=NOW),'off-all-personal')
  self.reg['hub_policy']['enabled']=False
  self.assertEqual(self.decision('talking')['status'],'OPTED_OUT')
 def test_stopped_owner_cannot_enroll_or_run_model(self):
  import importlib.util,sys
  sys.path.insert(0,str(ROOT/'tools/conversational-cues'));sys.path.insert(0,str(ROOT/'tools/continuation-checker'))
  spec=importlib.util.spec_from_file_location('fixture_stopped_pilot',ROOT/'tools/conversational-cues/pilot.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
  p=module.Pilot.__new__(module.Pilot);p.enabled=lambda:False;p.reconcile_membership=lambda:(_ for _ in ()).throw(AssertionError('stopped owner reconciled'))
  self.assertIsNone(p.tick())
 def test_explicit_optout_before_first_enrollment_does_not_require_active_join(self):
  self.native()
  off=self.m.change_member(self.reg,'new-chat','opt_out',author='Operator',reason='exclude before enrollment',now=NOW)
  self.publish(off,'exclude-before-join')
  self.assertEqual(self.decision()['status'],'OPTED_OUT')
  self.assertEqual(len(self.cat.catalog()['membership_entries']),1)
 def test_full_pending_queue_reports_capacity_and_retains_resumable_offset(self):
  p=self.proposal();path=Path(p['source_binding']['transcript_path'])
  for n in range(130):turn(path,ident='queued-'+str(n))
  self.publish(p);r=self.m.capture_completions(self.reg,'new-chat')
  self.assertEqual(len(r['pending']),128);self.assertEqual(r['scan_status'],'CAPACITY_PENDING')
  self.assertLess(r['offset'],path.stat().st_size)
 def test_new_member_first_completion_opens_exact_public_sources(self):
  p=self.proposal();path=Path(p['source_binding']['transcript_path']);turn(path,ident='first-source');self.publish(p)
  ticket=self.decision()['ticket'];records=self.m.acquire_member_windows(self.reg,ticket,['first-source'])
  self.assertEqual([r['ref']['role'] for r in records],['user','assistant'])
  self.assertTrue(all(r['ref']['chat_id']=='new-chat' for r in records));self.assertNotIn('PRIVATE',str(records))
 def test_new_member_author_can_publish_a_source_backed_handoff(self):
  p=self.proposal();path=Path(p['source_binding']['transcript_path']);turn(path,ident='first-source');self.publish(p)
  records=self.m.acquire_member_windows(self.reg,self.decision()['ticket'],['first-source'])
  from lumen_core.continuity_store import HandoffCatalog
  from lumen_core.workspace_controller_store import ControllerStore
  from lumen_core.workspace_controller import WorkspaceController
  from lumen_core.workspace_mcp import WorkspaceDispatcher
  dispatcher=WorkspaceDispatcher(WorkspaceController(ControllerStore(self.ws.path,self.ws.store_id)),owner='continuity-fixture')
  call=lambda tool,args:dispatcher.call(tool,args,metadata={'openai/session':'new-chat'})
  cat=HandoffCatalog(self.ws,lambda a:call('workspace_note',a),lambda a:call('workspace_journal',a),self.root/'runtime',registry=self.reg,scope={'principal':'continuity-fixture','chat_id':'new-chat'})
  h=handoff();h['source_chat_id']='new-chat';h['coverage'].update(completed_turn_ids=['first-source'],through_turn_id='first-source',source_windows=[r['ref'] for r in records]);h['claims'][0].update(source_refs=[records[1]['ref']],evidence_state='exact_passage')
  prepared=cat.prepare(h,load('sources').verify_sources(h,self.reg,{}),'new-member-handoff')
  result=cat.publish(prepared,self.compiler);self.assertEqual(result['phase'],'PUBLISHED');self.assertEqual(cat.catalog()['handoff_count'],1)
 def test_new_member_enrolls_publishes_and_receives_correction_past_128_heads(self):
  from tests.continuity_fixtures import published
  p=self.proposal();path=Path(p['source_binding']['transcript_path']);turn(path,ident='original')
  selection=load('select');coverage=load('coverage')
  def pressure(cut):
   data=self.cat.materialize(cut)
   for n in range(129):
    h=handoff();h.update(handoff_id='pressure-'+str(n),subject_key='zz-pressure-'+str(n))
    data['handoffs'].append(published(h,'N-synthetic-pressure-'+str(n)))
   return selection.build_cache(data,coverage.coverage_from({},data,{}),self.reg,datetime.now(timezone.utc))
  self.cat.publish_membership(p,'pressure-join',pressure)
  records=self.m.acquire_member_windows(self.reg,self.decision()['ticket'],['original'])
  source=load('sources');h=handoff();h.update(handoff_id='pressure-real-original',source_chat_id='new-chat')
  h['coverage'].update(completed_turn_ids=['original'],through_turn_id='original',source_windows=[r['ref'] for r in records]);h['claims'][0].update(source_refs=[records[-1]['ref']],evidence_state='exact_passage',statement=records[-1]['text'])
  first=self.cat.publish(self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'pressure-first'),pressure)
  turn(path,ident='correction');records=self.m.acquire_member_windows(self.reg,self.decision()['ticket'],['correction'])
  h=copy.deepcopy(h);h['handoff_id']='pressure-real-correction';h['coverage'].update(completed_turn_ids=['correction'],through_turn_id='correction',source_windows=[r['ref'] for r in records]);h['claims'][0].update(operation='revise',previous_ref={'note_ref':first['handoff_ref'],'item_id':'claim-1'},reason='Later source correction',source_refs=[records[-1]['ref']],statement=records[-1]['text'])
  later=self.cat.publish(self.cat.prepare(h,source.verify_sources(h,self.reg,{}),'pressure-correction'),pressure)
  cache=json.loads((self.root/'runtime/cache.json').read_text(encoding='utf-8'));self.assertLessEqual(cache['active_subject_count'],128);self.assertGreater(cache['omitted_subject_count'],0)
  packet=selection.select_handoffs(cache,'new-chat','harbor',datetime.now(timezone.utc),authorized_member=True)
  self.assertEqual(packet['status'],'AVAILABLE');self.assertIn(later['handoff_ref'],packet['cards'][0]['source_refs'])
 def test_revoked_background_result_settles_without_replay_or_stuck_pointer(self):
  import importlib.util,sys
  from unittest.mock import Mock,patch
  from lumen_core.continuity_membership import MembershipRevoked
  sys.path.insert(0,str(ROOT/'tools/conversational-cues'));sys.path.insert(0,str(ROOT/'tools/continuation-checker'))
  spec=importlib.util.spec_from_file_location('fixture_revoked_pilot',ROOT/'tools/conversational-cues/pilot.py');module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
  p=module.Pilot.__new__(module.Pilot);job=self.root/'job-009';job.mkdir();raw=b'{"exact_saved_result":true}';(job/'publication.json').write_bytes(raw)
  p.state={'reviews':8,'calls':{'day':13},'inflight':str(job),'status':'reviewing'};p.save=Mock();p.enabled=Mock(return_value=True)
  with patch.object(module.Pilot,'tick',side_effect=MembershipRevoked('REVOKED_HELD:fixture')):p.guarded_tick()
  self.assertIsNone(p.state.get('inflight'));self.assertEqual(p.state['status'],'ready');self.assertEqual(p.state['calls'],{'day':13})
  self.assertEqual((job/'publication.json').read_bytes(),raw);self.assertEqual(json.loads((job/'revoked-held.json').read_text())['status'],'REVOKED_HELD')

if __name__=='__main__':unittest.main()
