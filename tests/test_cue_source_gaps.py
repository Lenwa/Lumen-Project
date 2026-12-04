import importlib.util
import json
from pathlib import Path
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]

class SourceGapTests(unittest.TestCase):
    def test_repeated_unresolved_source_keeps_all_declarations_and_expected_hash_without_duplicates(self):
        path=ROOT/'tools/conversational-cues/source_gaps.py'
        self.assertTrue(path.exists(),'Need a deduplicated source-gap inventory')
        spec=importlib.util.spec_from_file_location('source_gap_test',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
        history={'view_vector_id':'fixed','episodes':[{'key':'source:old','record_sequences':[7,8],'source_gaps':[{'source_ref':'old','status':'SOURCE_ROUTE_UNRESOLVED'}]}],
                 'records':[{'sequence_no':i,'underlying_ref':{'object_id':'H'+str(i)},'source_routes':[{'source_ref':'old','binding':{'source_hash':'sha256:'+'a'*64}}]} for i in (7,8)]}
        with tempfile.TemporaryDirectory(dir=ROOT/'scripts') as tmp:
            target=Path(tmp)/'gaps.json';m.record_gaps(target,history);m.record_gaps(target,history)
            data=json.loads(target.read_text(encoding='utf-8'));self.assertEqual(len(data['sources']),1)
            source=next(iter(data['sources'].values()));self.assertEqual(len(source['declarations']),2)
            self.assertEqual(source['expected_sha256'],'sha256:'+'a'*64)
            self.assertFalse(source['original_recovered'])

    def test_conversation_group_does_not_invent_a_source_declaration_on_another_record(self):
        path=ROOT/'tools/conversational-cues/source_gaps.py';spec=importlib.util.spec_from_file_location('source_gap_decl_test',path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m)
        history={'view_vector_id':'fixed','episodes':[{'record_sequences':[7,8],'source_gaps':[{'source_ref':'X','status':'SOURCE_ROUTE_UNRESOLVED'}]}],
                 'records':[{'sequence_no':7,'source_routes':[{'source_ref':'X','binding':{'source_hash':'sha256:expected'}}]},
                            {'sequence_no':8,'source_routes':[{'source_ref':'Y'}]}]}
        with tempfile.TemporaryDirectory(dir=ROOT/'scripts') as tmp:
            result=m.record_gaps(Path(tmp)/'gaps.json',history)
            self.assertEqual(len(result['sources']),1)
            self.assertEqual([d['sequence'] for d in next(iter(result['sources'].values()))['declarations']],[7])

if __name__=='__main__':unittest.main()
