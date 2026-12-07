"""Freeze one declared R19 experiment; no automatic retries or directory creation.

The recommended official workflow is freeze -> analyze -> benchmark -> report.
Completed stages are read back, never silently rerun. An interrupted stage retains
all evidence and needs an explicitly new campaign, not a retry-until-green loop.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import argparse
import json
import os
import re
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import project_analysis as pa
import runtime_guard as guard
from r19_release import VERSION, require_release, runtime_identity, execution_identity, file_hash

PROTOCOL = 'r19_protocol.json'
DIGEST = 'r19_protocol.sha256'
LEDGER = 'r19_campaign_state.json'
LOCK = '.r19_formal.lock'
DESIGN_KEYS = {'schema','study_label','data_dir','raw_start','raw_end','primary_source_key',
               'benchmark_source_keys','source_selection_reason','timing_interpretation',
               'model_claim','traffic_claim','automatic_retries'}
REFERENCE_KEYS = ('vertices','edges','core_scope','mapping','mapping_qa','traffic_master',
                  'geometry_reference','mapping_review','mapping_corrections','topology_corrections',
                  'r17_segment_turn_review','r17_traffic_direction_review')


def now():
    return datetime.now(timezone.utc).isoformat()


def regular_results(root):
    root = Path(root).resolve(); folder=root/'results'
    if guard.is_link(folder) or not folder.is_dir():
        raise ValueError('Use the supplied existing regular results/ directory')
    if any(p.is_dir() or guard.is_link(p) for p in folder.iterdir()):
        raise ValueError('results/ must contain flat regular files only')
    return root,folder


def read_json(path):
    path=Path(path)
    if guard.is_link(path) or not path.is_file() or path.stat().st_size>32*1024**2:
        raise ValueError('Missing/linked/oversized JSON: '+path.name)
    result=json.loads(path.read_text(encoding='utf-8-sig'))
    if not isinstance(result,dict):raise ValueError('JSON object required: '+path.name)
    return result


def validate_design(d):
    from r6_audits import aware
    if set(d)!=DESIGN_KEYS:raise ValueError('FORMAL_DESIGN.json has missing/unknown fields')
    if d['schema']!='R19-formal-design-v1':raise ValueError('Wrong design schema')
    for k in DESIGN_KEYS-{'benchmark_source_keys','automatic_retries'}:
        if not isinstance(d[k],str) or not d[k].strip():raise ValueError('Nonempty design field required: '+k)
    if aware(d['raw_start'])>=aware(d['raw_end']):raise ValueError('Choose an explicit nonempty fixed raw window')
    keys=d['benchmark_source_keys']
    if (not isinstance(keys,list) or not keys or any(not isinstance(k,str) for k in keys)
            or len(keys)!=len(set(keys)) or keys[0]!=d['primary_source_key']):
        raise ValueError('Unique declared source keys required; primary must be first')
    if any(re.fullmatch(r'\d+:\d+:\d+:(?:1|-1)',k) is None for k in keys):
        raise ValueError('Use stable directed segment keys, not parent feature IDs')
    if type(d['automatic_retries']) is not int or d['automatic_retries']!=0:
        raise ValueError('Automatic retries must remain zero')
    expected={'timing_interpretation':'describe_all_valid_with_precision_flags',
              'model_claim':'recorded_directed_segment_hypothesis_not_verified_legal_routing',
              'traffic_claim':'exploratory_observed_cohort_not_citywide_or_causal'}
    if any(d[k]!=v for k,v in expected.items()):raise ValueError('Unsupported claim/acceptance policy')
    return d


def frozen_sources(root):
    from r18_protocol import source_snapshot
    result=source_snapshot(root)
    for name in ('FORMAL_DESIGN.json','requirements.txt','Project_Introduction.pdf'):
        p=Path(root)/name
        if guard.is_link(p) or not p.is_file():raise ValueError('Missing/linked protocol input: '+name)
        result[name]={'bytes':p.stat().st_size,'sha256':file_hash(p),'scope':'file_bytes'}
    return result


def overrides_for(design, *, benchmark=False, binding=None):
    from run_project import profile_overrides
    opts=profile_overrides('formal')
    opts.update(shared_data_dir=design['data_dir'],raw_source=design['data_dir'],
                raw_start=design['raw_start'],raw_end=design['raw_end'],raw_window_context={},
                benchmark_enabled=benchmark,benchmark_model='segment',benchmark_entry_policy='advisory',
                r15_segment_comparison_enabled=True,r16_segment_controls_enabled=True,
                r16_segment_traffic_enabled=True,r16_mapping_review_enabled=True,
                r16_process_diagnostics_enabled=False,r17_process_mode='off',
                r18_suite_timing_policy='collect_all_valid',r19_protocol_binding=binding or {})
    return opts


def hard_design_checks(cfg):
    """A descriptive claim is not permission to weaken scientific validity."""
    if cfg['target_l1_error']>1e-5 or cfg['timing_cv_warning_pct']!=15.0:
        raise ValueError('Keep L1 <= 1e-5 and the inherited CV 15% flag')
    if cfg['traffic_mode']!='raw' or cfg['raw_demo_mode']:
        raise ValueError('Formal analysis requires real supplied raw, not demo/snapshot')
    if (cfg['benchmark_forks']!=5 or cfg['benchmark_repeats']!=3 or
            cfg['sample_seeds']!=[42,2026] or cfg['benchmark_partitions']!=[2]):
        raise ValueError('R19 fixed formal plan is five JVMs, three rounds, two seeds, two partitions')
    if (not cfg['benchmark_require_ac_power'] or cfg['benchmark_max_host_memory_pct']>90 or
            cfg['benchmark_driver_reserve_gib']<1.5 or cfg['benchmark_min_available_gib']<1 or
            cfg['benchmark_solver_timeout_seconds']!=600 or cfg['benchmark_process_timeout_seconds']!=14400):
        raise ValueError('Formal hardware/timeout guards must not be weakened')
    return cfg


def reference_signatures(root,cfg):
    from run_project import path_at
    result={}
    for key in REFERENCE_KEYS:
        value=cfg.get(key)
        if not value:continue
        path=path_at(root,value)
        if guard.is_link(path) or not path.is_file():raise ValueError('Missing/linked reference: '+key)
        result[key]={'path':str(path),'bytes':path.stat().st_size,'sha256':file_hash(path)}
    return result


@contextmanager
def campaign_lock(root):
    root,folder=regular_results(root)
    if any((folder/n).exists() for n in ('.project_run.lock','.r17_suite.lock')):
        raise RuntimeError('Another analysis/benchmark is active; do not run notebooks concurrently')
    p=folder/LOCK
    try:fd=os.open(p,os.O_CREAT|os.O_EXCL|os.O_WRONLY)
    except FileExistsError:raise RuntimeError('Formal campaign lock exists; confirm no live process before manual recovery')
    try:
        os.write(fd,str(os.getpid()).encode('ascii'));os.close(fd);fd=None
        yield folder
    finally:
        if fd is not None:os.close(fd)
        p.unlink(missing_ok=True)


def read_protocol(root, *, verify_current=True):
    root,folder=regular_results(root)
    p=folder/PROTOCOL; dp=folder/DIGEST
    obj=read_json(p)
    if guard.is_link(dp) or not dp.is_file() or dp.read_text(encoding='ascii').strip()!=file_hash(p):
        raise ValueError('Frozen protocol checksum mismatch')
    if obj.get('version')!=VERSION or obj.get('schema')!='R19-frozen-protocol-v1':
        raise ValueError('Wrong protocol release/schema')
    validate_design(obj['design'])
    if verify_current:
        require_release(root)
        if obj['source_binding']!=frozen_sources(root):raise RuntimeError('Code/config/design changed after freeze')
        if obj['python_runtime']!=runtime_identity():raise RuntimeError('Python interpreter/package versions changed after freeze')
        from run_project import load_config
        cfg=hard_design_checks(load_config(root,overrides_for(obj['design'])))
        if cfg!=obj['analysis_configuration']:raise RuntimeError('Effective analysis configuration changed after freeze')
        if reference_signatures(root,cfg)!=obj['reference_inputs']:raise RuntimeError('Reference inputs changed after freeze')
    return obj,{'protocol_id':obj['protocol_id'],'sha256':file_hash(p)}


def freeze(root):
    root,folder=regular_results(root)
    with campaign_lock(root):
        if (folder/PROTOCOL).exists():
            obj,_=read_protocol(root)
            return {'status':'ALREADY_FROZEN_NOT_CHANGED','protocol_id':obj['protocol_id']}
        require_release(root)
        if any((folder/n).exists() for n in ('run_manifest.json','benchmark_only_latest.json','r17_benchmark_suite_latest.json',LEDGER,DIGEST)):
            raise RuntimeError('Freeze a new campaign in a clean R19 project; do not relabel pilot evidence')
        design=validate_design(read_json(root/'FORMAL_DESIGN.json'))
        from local_paths import resolve_data_dir,check_inputs
        from run_project import load_config
        resolve_data_dir(root,design['data_dir']);check_inputs(root,design['data_dir'])
        cfg=hard_design_checks(load_config(root,overrides_for(design)))
        obj={'schema':'R19-frozen-protocol-v1','version':VERSION,'protocol_id':uuid.uuid4().hex,
             'created_utc':now(),'design':design,'source_binding':frozen_sources(root),
             'python_runtime':runtime_identity(),'execution_identity':execution_identity(root),
             'reference_inputs':reference_signatures(root,cfg),'analysis_configuration':cfg,
             'benchmark_configuration':hard_design_checks(load_config(root,overrides_for(design,benchmark=True))),
             'raw_snapshot_rule':'Selected raw payload bytes are bound by the inherited main analysis audit before use; fixed date/version filters apply.',
             'planned_retries':0,'cv_policy':'15 percent remains a precision flag, not a course-completion barrier',
             'semantic_approval':'No automatic approval of traffic mapping, direction or legal turns'}
        pa.write_json(folder,PROTOCOL,obj)
        (folder/DIGEST).write_text(file_hash(folder/PROTOCOL)+'\n',encoding='ascii')
        pa.write_json(folder,LEDGER,{'version':VERSION,'protocol_id':obj['protocol_id'],'stages':{}})
        return {'status':'FROZEN_BEFORE_ANALYSIS','protocol_id':obj['protocol_id'],
                'sources':design['benchmark_source_keys'],'jvm_forks':5,'rounds_per_fork':3}


def load_ledger(folder,protocol_id):
    value=read_json(Path(folder)/LEDGER)
    if value.get('version')!=VERSION or value.get('protocol_id')!=protocol_id or not isinstance(value.get('stages'),dict):
        raise ValueError('Campaign ledger does not match frozen protocol')
    return value


def stage_artifact(folder,row):
    from r16_bundle import bound_file
    p=bound_file(folder,row['manifest'],{row['manifest']:row})
    return read_json(p)


def completed_stage(folder,ledger,name):
    row=ledger['stages'].get(name)
    if row is None:return None
    if row.get('state')!='COMPLETED':
        raise RuntimeError('Previous formal '+name+' stage did not complete. Evidence retained; no automatic restart.')
    stage_artifact(folder,row)
    return {'status':'ALREADY_COMPLETED_NOT_RERUN','stage':name,**row}


def finish_stage(folder,ledger,name,manifest,state='COMPLETED'):
    p=Path(folder)/manifest
    ledger['stages'][name].update(state=state,finished_utc=now(),manifest=manifest,
                                  bytes=p.stat().st_size,sha256=file_hash(p))
    pa.write_json(folder,LEDGER,ledger)


def analyze(root):
    root,folder=regular_results(root)
    with campaign_lock(root):
        protocol,binding=read_protocol(root);ledger=load_ledger(folder,protocol['protocol_id'])
        existing=completed_stage(folder,ledger,'analysis')
        if existing:return existing
        if (folder/'run_manifest.json').exists():raise RuntimeError('Unregistered main result exists; do not overwrite')
        # Create/update the controller ledger BEFORE Project snapshots results/.
        ledger['stages']['analysis']={'state':'RUNNING','started_utc':now()};pa.write_json(folder,LEDGER,ledger)
        try:
            from run_project import run
            result=run(root,overrides_for(protocol['design'],binding=binding))
            if (result.get('state')!='COMPLETED_WITH_DATA_QUALIFICATIONS' or
                    result.get('input_output_guard',{}).get('passed') is not True or
                    result.get('r16_segment_analysis',{}).get('status')!='NUMERICALLY_VALIDATED_SEGMENT_EXPERIMENT'):
                raise RuntimeError('Analysis/segment validation did not complete')
            read_protocol(root)
            finish_stage(folder,ledger,'analysis','run_manifest.json')
            return {'status':'ANALYSIS_COMPLETED_WITH_DISCLOSED_LIMITATIONS','run_id':result['run_id']}
        except BaseException as exc:
            ledger['stages']['analysis'].update(state='FAILED',finished_utc=now(),error=type(exc).__name__+': '+str(exc))
            pa.write_json(folder,LEDGER,ledger);raise


def benchmark(root):
    root,folder=regular_results(root)
    with campaign_lock(root):
        protocol,binding=read_protocol(root);ledger=load_ledger(folder,protocol['protocol_id'])
        if not completed_stage(folder,ledger,'analysis'):raise RuntimeError('Complete formal analysis first')
        main=stage_artifact(folder,ledger['stages']['analysis'])
        if main.get('r19_formal_protocol')!=binding:raise ValueError('Analysis is not bound to this formal protocol')
        existing=completed_stage(folder,ledger,'benchmark')
        if existing:return existing
        opts=overrides_for(protocol['design'],benchmark=True,binding=binding)
        from run_project import load_config
        from r10_environment import preflight
        admission=preflight(folder,load_config(root,opts),'r19_formal_entry')
        if admission.get('admitted') is not True:
            # No campaign attempt has started. Rechecking admission is not resampling timing.
            return {'status':'BLOCKED_BEFORE_MEASUREMENT','measurements':0,'issues':admission.get('issues',[])}
        ledger['stages']['benchmark']={'state':'RUNNING','started_utc':now()};pa.write_json(folder,LEDGER,ledger)
        try:
            from r17_suite import run_suite, verify_suite
            suite=run_suite(root,opts,source_keys=protocol['design']['benchmark_source_keys'],compare_diagnostics=False)
            if not verify_suite(folder)['verified']:raise RuntimeError('Suite integrity failed')
            from r19_acceptance import assess_attempt
            from r16_bundle import bound_file
            reports=[]
            for row in suite['attempts']:
                a=read_json(bound_file(folder,row['manifest'],{row['manifest']:row}))
                if a.get('r19_formal_protocol')!=binding:raise ValueError('Attempt formal binding mismatch')
                reports.append(assess_attempt(a,identity_verified=row.get('identity_verified') is True))
            complete=(suite.get('collection_complete') is True and len(reports)==len(protocol['design']['benchmark_source_keys'])
                      and all(r['technical_validity_passed'] for r in reports))
            read_protocol(root)
            finish_stage(folder,ledger,'benchmark','r17suite_'+suite['suite_id']+'_manifest.json',
                         'COMPLETED' if complete else 'STOPPED_TECHNICAL_OR_ENVIRONMENT')
            return {'status':'COLLECTION_COMPLETE_FOR_DESCRIPTIVE_REPORT' if complete else 'STOPPED_TECHNICAL_OR_ENVIRONMENT',
                    'suite_id':suite['suite_id'],'strict_all_precise':suite.get('all_cases_qualified',False),
                    'sources':reports,'all_old_strict_statuses_retained':True}
        except BaseException as exc:
            ledger['stages']['benchmark'].update(state='FAILED',finished_utc=now(),error=type(exc).__name__+': '+str(exc))
            pa.write_json(folder,LEDGER,ledger);raise


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project',default=str(Path(__file__).resolve().parent))
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--freeze',action='store_true');g.add_argument('--analyze',action='store_true')
    g.add_argument('--benchmark',action='store_true');g.add_argument('--verify',action='store_true')
    args=p.parse_args(argv)
    if args.freeze:result=freeze(args.project)
    elif args.analyze:result=analyze(args.project)
    elif args.benchmark:result=benchmark(args.project)
    else:
        value,binding=read_protocol(args.project)
        result={'status':'FROZEN_PROTOCOL_VERIFIED',**binding}
    print(json.dumps(result,ensure_ascii=False,indent=2))
    return 2 if result['status'] in {'BLOCKED_BEFORE_MEASUREMENT','STOPPED_TECHNICAL_OR_ENVIRONMENT'} else 0


if __name__=='__main__':raise SystemExit(main())
