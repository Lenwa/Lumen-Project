"""Frozen controller evidence stays openable without counting headers as reads."""
import json
import sys
import unittest
from pathlib import Path
from tests import test_growing_cue_pilot as fixture

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools/conversational-cues'))
import review_runtime as m

class DeferredEvidenceTests(unittest.TestCase):
 def packet(self):
  self.record={'ref':{'kind':'archive_event','object_id':'old-1','revision':1},'text':'Navigation preview. '*12+'The saved answer is amber.','author':'Reviewer'}
  return 'TASK\nKeep source boundaries.\nEND TASK\n'+json.dumps({'evidence':[self.record],'actions':[],'fixed_view':True})
 def pack(self,text):return m.pack_review_input({'records':[{'ref':{'id':'current'},'text':'Current work.'}]},text,[],32768,stage_controller_evidence=True)
 def test_opt_in_keeps_current_sources_and_defers_only_controller_bodies(self):
  text=self.packet();plain=m.pack_review_input({},text,[],32768);p=self.pack(text)
  self.assertIn(self.record,plain['exposed_records']);self.assertNotIn(self.record,p['exposed_records'])
  self.assertEqual([r['text'] for r in p['exposed_records']],['Current work.'])
  header=json.loads(p['text'])['data']['controller']['evidence'][0]
  self.assertNotIn('text',header);self.assertNotIn('amber',p['text']);self.assertEqual(header['ref'],self.record['ref'])
  self.assertEqual(header['packet_trace']['path'],['evidence',0]);self.assertIn(self.record['ref'],p['omitted_refs'])
  with self.assertRaises(ValueError):m.validate_visible_support([{'ref':self.record['ref'],'quote':'amber'}],p['exposed_records'])
 def test_exact_expansion_is_evidence_and_only_full_typed_path_is_accepted(self):
  text=self.packet();p=self.pack(text)
  self.assertEqual(m.expand_review_trace(p,text,['evidence',0]),self.record)
  for path in (['evidence'],['evidence',True],['evidence',0.0],['evidence',-1],['evidence',1],['evidence',0,'text'],['fixed_view']):
   with self.subTest(path=path),self.assertRaises(ValueError):m.expand_review_trace(p,text,path)
  with self.assertRaises(ValueError):m.expand_review_trace(p,text+' ',['evidence',0])
  p['reconstruction']['deferred_evidence'][0]['ref']['revision']=True
  with self.assertRaises(ValueError):m.expand_review_trace(p,text,['evidence',0])
 def test_unstaged_record_is_not_an_expandable_evidence_trace(self):
  text=self.packet();plain=m.pack_review_input({},text,[],32768)
  with self.assertRaises(ValueError):m.expand_review_trace(plain,text,['evidence',0])
 def test_same_thread_updates_keep_headers_without_leaking_the_old_body(self):
  text=self.packet();p=self.pack(text);stream=m.ReviewStream();stream.packet(m.delivered_controller_packet(p),actor_id='actor')
  updated=text.replace('"fixed_view": true','"fixed_view": false');q=self.pack(updated)
  delta=stream.packet(m.delivered_controller_packet(q),actor_id='actor')
  self.assertNotIn('amber',delta);self.assertNotIn('new_evidence',json.loads(delta)['changes'])
  old_header=json.loads(p['text'])['data']['controller']['evidence'][0]
  registry={};m.remember_review_trace(registry,p,text,[old_header]);m.remember_review_trace(registry,q,updated,json.loads(delta)['changes'].get('new_evidence',[]))
  self.assertEqual(m.read_review_trace(registry,old_header['packet_trace'])['records'],[self.record])
  guessed=json.loads(q['text'])['data']['controller']['evidence'][0]['packet_trace']
  with self.assertRaises(ValueError):m.read_review_trace(registry,guessed)
 def test_delta_new_record_address_opens_and_earlier_address_survives(self):
  text=self.packet();p=self.pack(text);opening=json.loads(p['text'])['data']['controller']['evidence'];registry={};stream=m.ReviewStream()
  m.remember_review_trace(registry,p,text,opening);stream.packet(m.delivered_controller_packet(p),actor_id='actor')
  data=json.loads(text.split('END TASK\n',1)[1]);new={'ref':{'id':'new'},'text':'New bounded record.'};data['evidence'].append(new)
  updated='END TASK\n'+json.dumps(data);q=self.pack(updated);delta=json.loads(stream.packet(m.delivered_controller_packet(q),actor_id='actor'))
  m.remember_review_trace(registry,q,updated,delta['changes']['new_evidence'])
  self.assertEqual(len(delta['changes']['new_evidence']),1)
  self.assertEqual(m.read_review_trace(registry,delta['changes']['new_evidence'][0]['packet_trace'])['records'],[new])
  self.assertEqual(m.read_review_trace(registry,opening[0]['packet_trace'])['records'],[self.record])
 def test_oversized_evidence_keeps_inline_access_and_other_indices_still_open(self):
  text=self.packet();data=json.loads(text.split('END TASK\n',1)[1]);large={'ref':{'id':'large'},'text':'x'*24100}
  data['evidence'].insert(0,large);text='END TASK\n'+json.dumps(data);p=self.pack(text)
  self.assertIn(large,p['exposed_records']);self.assertEqual(m.expand_review_trace(p,text,['evidence',1]),self.record)
  with self.assertRaises(ValueError):m.expand_review_trace(p,text,['evidence',0])
 def test_actual_prior_action_descriptor_remains_openable(self):
  text=self.packet();data=json.loads(text.split('END TASK\n',1)[1]);data['actions']=[{'claim':'older claim'}];text='END TASK\n'+json.dumps(data);p=self.pack(text)
  descriptor=json.loads(p['text'])['data']['controller']['prior_action_trace'];traces={descriptor['packet_sha256']:(p,text)}
  self.assertEqual(m.read_review_trace(traces,descriptor)['prior_reasoner_claim'],data['actions'])
 def test_actor_local_route_shape_and_typed_identity_are_required(self):
  text=self.packet();p=self.pack(text);sha=p['reconstruction']['controller_packet_sha256'];traces={sha:(p,text)}
  good={'packet_sha256':sha,'path':['evidence',0]}
  result=m.read_review_trace(traces,good);self.assertEqual(result['records'],[self.record]);self.assertNotIn('prior_reasoner_claim',result)
  for target in (None,[],dict(good,extra=True),dict(good,packet_sha256=[]),dict(good,packet_sha256='unknown')):
   with self.subTest(target=target),self.assertRaises(ValueError):m.read_review_trace(traces,target)
  claim=m.read_review_trace(traces,dict(good,path=['actions']));self.assertNotIn('records',claim)

class EvidenceTraceIntegrationTests(unittest.TestCase):
 setUp=fixture.GrowingCuePilotTests.setUp
 association=fixture.GrowingCuePilotTests.association
 audit_seed=fixture.GrowingCuePilotTests.audit_seed
 def exercise(self,read_first,typed_forgery=False):
  import hashlib
  base,a,entry=self.audit_seed();self.p.c['episode_packaging']={'enabled':True,'stage_controller_evidence':True};self.mod.NativeModel.thread='actor-evidence'
  record={'ref':{'store_kind':'CORE','kind':'archive_event','object_id':'old-status','revision':1},'text':'Archived status context. '*9+'The archived inspection is pending.'}
  text='END TASK\n'+json.dumps({'evidence':[record],'actions':[]})
  original=self.p.research.call
  def call(name,args):
   result=original(name,args);result['packet_text']=text;return result
  self.p.research.call=call
  check={'id':'A1','target_ref':entry['ref'],'disposition':'retain','reason':'The archived record supplies the status.','evidence':[{'ref':record['ref'],'quote':'The archived inspection is pending.'}]}
  if typed_forgery:check['evidence'][0]['ref']=dict(record['ref'],revision=True)
  self.outputs=([{'action':{'kind':'READ_SOURCE','target':{'packet_trace':{'packet_sha256':hashlib.sha256(text.encode()).hexdigest(),'path':['evidence',0]}}}}] if read_first else [])+[{'action':None,'association':None,'selected_ids':[],'web_check':check}]
  self.p.review('t1');manifest=json.loads(self.ws.get(base['note_id'])['body']);last=manifest['web_review']['last_check']
  self.assertNotIn('The archived inspection is pending.',self.prompts[0]);self.assertIn('packet_trace',self.prompts[0])
  if read_first:
   self.assertIn('The archived inspection is pending.',self.prompts[1]);self.assertIn('"records"',self.prompts[1])
   if typed_forgery:self.assertEqual(last['origin'],'RUNNER_DEFERRAL')
   else:self.assertEqual(last['disposition'],'retain')
  else:self.assertEqual(last['origin'],'RUNNER_DEFERRAL')
  self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['status'],'ready')
 def test_read_record_can_support_final_review(self):self.exercise(True)
 def test_unopened_record_cannot_support_final_review(self):self.exercise(False)
 def test_boolean_revision_is_not_the_read_integer_revision(self):self.exercise(True,typed_forgery=True)
 def test_all_citation_validators_use_typed_source_identity(self):
  record={'ref':{'revision':1},'text':'bounded evidence'};e=[{'ref':{'revision':True},'quote':'bounded'}]
  with self.assertRaises(ValueError):m.validate_visible_support(e,[record])
  with self.assertRaises(ValueError):self.mod.validate_evidence(e,[record])

if __name__=='__main__':unittest.main()
