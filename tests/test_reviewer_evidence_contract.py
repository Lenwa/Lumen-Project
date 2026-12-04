"""Quote validity and storage budget, not a hidden four-item rule."""
import copy,json,sys,unittest
from pathlib import Path
from tests import test_growing_cue_pilot as fixture
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT/'tools/conversational-cues'))
import pilot,focused_discovery

class EvidenceContractTests(unittest.TestCase):
 def test_five_valid_items_allowed_and_fifth_forgery_rejected(self):
  record={'ref':{'store_kind':'WORKING_SOURCE','id':'quoted'},'text':'One two three four five.'}
  evidence=[{'ref':record['ref'],'quote':q} for q in ('One','two','three','four','five')]
  self.assertEqual(pilot.validate_evidence(evidence,[record]),[])
  evidence[-1]['quote']='fabricated'
  with self.assertRaises(ValueError):pilot.validate_evidence(evidence,[record])
 def test_empty_wrong_shape_and_long_quotes_still_refused(self):
  r={'ref':{'id':'test'},'text':'x'*1001}
  for e in ([],None,{},[{'ref':r['ref'],'quote':r['text']}]):
   with self.subTest(e=type(e).__name__),self.assertRaises(ValueError):pilot.validate_evidence(e,[r])
 def test_focused_contract_declares_shared_quote_and_reply_rules(self):
  from review_runtime import ASSOCIATION_EVIDENCE_RULE
  self.assertIn(ASSOCIATION_EVIDENCE_RULE,focused_discovery.CONTROLS)
  self.assertIn('1,000',ASSOCIATION_EVIDENCE_RULE);self.assertIn('16,384',ASSOCIATION_EVIDENCE_RULE)

class EvidencePersistenceTests(unittest.TestCase):
 setUp=fixture.GrowingCuePilotTests.setUp
 association=fixture.GrowingCuePilotTests.association
 audit_seed=fixture.GrowingCuePilotTests.audit_seed
 def test_five_quotes_survive_publication_without_trimming(self):
  self.p.c['web_review']={'enabled':False};a=self.association();a['evidence']*=5
  self.outputs=[{'action':None,'association':a,'selected_ids':[]}];self.p.review('t1')
  manifest=json.loads(self.ws.get(self.web['note_id'])['body']);saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
  self.assertEqual(len(saved['evidence']),5);self.assertIsNone(self.p.state['inflight'])
  from review_runtime import ASSOCIATION_EVIDENCE_RULE
  self.assertIn(ASSOCIATION_EVIDENCE_RULE,self.prompts[0])
 def test_web_amendment_and_check_accept_five_actual_quotes(self):
  base,a,entry=self.audit_seed();context=self.p.source_context();e=[{'ref':context['map']['source'],'quote':'Listening, trying and returning.'}]*5
  proposal=self.association('Five supplied passages remain an attributed interpretation.','A1');proposal['evidence']=e
  check={'id':'A1','target_ref':entry['ref'],'disposition':'refine','reason':'More exact support without a new truth claim.','evidence':e}
  self.outputs=[{'action':None,'association':proposal,'selected_ids':[],'web_check':check}];self.p.review('t1')
  manifest=json.loads(self.ws.get(base['note_id'])['body']);saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
  self.assertEqual(len(saved['last_refinement']['evidence']),5);self.assertEqual(len(manifest['web_review']['last_check']['evidence']),5)
 def test_bad_fifth_item_rejects_entire_amendment(self):
  base,a,entry=self.audit_seed();proposal=self.association('Must not publish this unsupported amendment.','A1');proposal['evidence']*=5;proposal['evidence'][-1]=dict(proposal['evidence'][-1],quote='not delivered')
  check={'id':'A1','target_ref':entry['ref'],'disposition':'refine','reason':'Check every item.','evidence':[{'ref':entry['ref'],'quote':a['cue']}]}
  self.outputs=[{'action':None,'association':proposal,'selected_ids':[],'web_check':check}];self.p.review('t1')
  manifest=json.loads(self.ws.get(base['note_id'])['body']);saved=self.p.associations().get(self.p.associations().index(manifest)['A1'])[0]
  self.assertEqual(saved,a);self.assertEqual(manifest['web_review']['last_check']['origin'],'RUNNER_DEFERRAL')
 def test_stored_note_budget_rejects_whole_growth_without_stranding_owner(self):
  self.p.c['web_review']={'enabled':False};a=self.association();a['evidence']*=100
  self.outputs=[{'action':None,'association':a,'selected_ids':['NEW']}];self.p.review('t1')
  self.assertEqual(json.loads(self.ws.get(self.web['note_id'])['body'])['association_count'],0)
  self.assertIsNone(self.p.state['inflight']);self.assertEqual(self.p.state['status'],'ready');self.assertEqual(len(self.prompts),1)
  receipt=json.loads((self.root/'jobs/job-001/receipt.json').read_text());self.assertEqual(receipt['proposal_rejection']['reason'],'ASSOCIATION_BODY_LIMIT')

if __name__=='__main__':unittest.main()
