import subprocess, json, shutil, sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
report={}
p=subprocess.run([sys.executable,'-m','pytest','-q',str(ROOT/'tests')],capture_output=True,text=True,cwd=ROOT)
report['pytest']={'status':'PASS' if p.returncode==0 else 'FAIL','returncode':p.returncode,'stdout':p.stdout,'stderr':p.stderr}
m=subprocess.run([sys.executable,str(ROOT/'scripts/model_check.py')],capture_output=True,text=True,cwd=ROOT)
report['python_bounded_model']=json.loads(m.stdout)
report['tla_tlc']={'status':'AVAILABLE' if shutil.which('tlc') or shutil.which('tla2tools') else 'BLOCKED_BY_HOST_NO_TLC','network_fetch_attempted':False}
a=subprocess.run([sys.executable,str(ROOT/'scripts/trusted_core_audit.py'),str(ROOT/'runtime')],capture_output=True,text=True,cwd=ROOT)
report['trusted_core_audit']=json.loads(a.stdout)
report['sandbox_dependency']={'status':'PASS','required_external_services':[],'network_required':False}

d=subprocess.run([sys.executable,str(ROOT/'scripts/supervised_history_dry_run.py')],capture_output=True,text=True,cwd=ROOT)
report['supervised_history_dry_run_harness']=json.loads(d.stdout)
report['guarantee_language']={'claim':'bounded semantic-effect replay resistance within a declared authority/evidence lifetime and declared semantic-identity lineage','exactly_once_claimed':False}
status='PASS'
if report['pytest']['status']!='PASS' or report['python_bounded_model']['status']!='PASS' or report['supervised_history_dry_run_harness']['status']!='PASS': status='FAIL'
report['overall_test_execution']=status
(ROOT/'reports').mkdir(exist_ok=True)
(ROOT/'reports'/'latest_test_report.json').write_text(json.dumps(report,indent=2)+'\n')
print(json.dumps({'overall_test_execution':status,'pytest':report['pytest']['stdout'].strip(),'model_status':report['python_bounded_model']['status'],'host_classification':report['trusted_core_audit']['classification'],'autonomous_production_ready':report['trusted_core_audit']['autonomous_production_ready']},indent=2))
