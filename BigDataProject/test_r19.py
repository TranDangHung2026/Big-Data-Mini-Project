"""Synthetic R19 policy/integration tests. These are not experimental results."""
from __future__ import annotations
import sys
sys.dont_write_bytecode=True
import copy
import hashlib
import io
import itertools
import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import numpy as np
import pandas as pd
import project_analysis as pa
import r19_acceptance as ac
import r19_formal as fm
import r19_report as report
import r19_release as release
import run_project

ROOT=Path(__file__).resolve().parent


def design_fixture():
    # Synthetic configuration, never derived from the notebook user's live design.
    return {'schema':'R19-formal-design-v1','study_label':'synthetic test only',
        'data_dir':'/synthetic/data','raw_start':'2026-10-22T00:00:00+07:00',
        'raw_end':'2026-11-11T21:35:00+07:00','primary_source_key':'1:0:2:1',
        'benchmark_source_keys':['1:0:2:1'],'source_selection_reason':'synthetic source choice',
        'timing_interpretation':'describe_all_valid_with_precision_flags',
        'model_claim':'recorded_directed_segment_hypothesis_not_verified_legal_routing',
        'traffic_claim':'exploratory_observed_cohort_not_citywide_or_causal','automatic_retries':0}


def gate(precise=True,n=12):
    return dict(status='QUALIFIED_LOCAL_TIMING' if precise else 'UNQUALIFIED_TIMING',
        performance_claim_ready=precise,timing_precision_qualified=precise,
        measurements_retained=n,planned_measurements=n,timing_warning_configurations=0 if precise else 1,
        **{k:True for k in ac.HARD_FLAGS},**{k:0 for k in ac.ZERO_FIELDS})


def attempt(precise=True,n=12):
    return dict(state='BENCHMARK_ONLY_COMPLETED',input_output_guard={'passed':True},
                benchmark_measurement_gate=gate(precise,n))


def measurements(forks=3,rounds=2):
    rows=[]
    for alg,fork,repeat in itertools.product(['pagerank','ppr'],range(1,forks+1),range(1,rounds+1)):
        rows.append(dict(case_id='whole_graph_p2',algorithm=alg,fork_id=fork,repeat=repeat,
            vertices=10,edges=20,partitions=2,iterations=80,solver_time_sec=10.+fork*.01,
            error_bound_l1=1e-8,residual_l1=1e-9,certified=True,source_id=1 if alg=='ppr' else np.nan,
            gc_time_ms=5,jvm_process_cpu_sec=9,jvm_compilation_time_ms=1))
    return pd.DataFrame(rows),dict(planned_forks=forks,rounds_per_fork=rounds,unique_cases=1,
        planned_measurements=len(rows),benchmark_ppr_source_id=1,iterations_fixed=80),


def cfg():return {'target_l1_error':1e-5,'timing_cv_warning_pct':15.}


class AcceptanceTests(unittest.TestCase):
    def test_precise_and_descriptive_are_separate(self):
        r=ac.assess_attempt(attempt(),identity_verified=True)
        self.assertTrue(r['descriptive_reportable']);self.assertTrue(r['strict_timing_precision_passed'])
    def test_warning_is_reportable_not_promoted(self):
        x=attempt(False);old=copy.deepcopy(x);r=ac.assess_attempt(x,identity_verified=True)
        self.assertTrue(r['descriptive_reportable']);self.assertFalse(r['strict_timing_precision_passed'])
        self.assertEqual(x,old);self.assertFalse(r['original_evidence_reclassified'])
    def test_each_hard_flag_is_mandatory(self):
        for k in ac.HARD_FLAGS:
            for val in [False,None,1,'true']:
                with self.subTest(k=k,val=val):
                    x=attempt(False);x['benchmark_measurement_gate'][k]=val
                    self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_each_zero_field_is_mandatory(self):
        for k in ac.ZERO_FIELDS:
            for val in [None,1,False,'0']:
                with self.subTest(k=k,val=val):
                    x=attempt();x['benchmark_measurement_gate'][k]=val
                    self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_identity_not_inferred(self):self.assertFalse(ac.assess_attempt(attempt())['descriptive_reportable'])
    def test_empty_or_incomplete_count_not_valid(self):
        for val in [0,None,True,11]:
            x=attempt();x['benchmark_measurement_gate']['measurements_retained']=val
            self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_unfinished_not_valid(self):
        for v in ['FAILED','RUNNING','BENCHMARK_ONLY_BLOCKED']:
            x=attempt();x['state']=v;self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_guard_cannot_be_bypassed(self):
        x=attempt();x['input_output_guard']['passed']=False
        self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_unsupported_status_rejected(self):
        x=attempt();x['benchmark_measurement_gate']['status']='PASS'
        self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_contradictory_precise_gate_rejected(self):
        x=attempt();x['benchmark_measurement_gate']['performance_claim_ready']=False
        self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_contradictory_warning_gate_rejected(self):
        x=attempt(False);x['benchmark_measurement_gate']['performance_claim_ready']=True
        self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])
    def test_unknown_precision_rejected(self):
        x=attempt();del x['benchmark_measurement_gate']['timing_precision_qualified']
        self.assertFalse(ac.assess_attempt(x,identity_verified=True)['descriptive_reportable'])


class MeasurementTests(unittest.TestCase):
    def setUp(self):self.f,self.p=measurements()
    def test_grid_valid(self):self.assertEqual(len(ac.validate_measurements(self.f,self.p,cfg())),12)
    def test_grid_missing_row(self):
        with self.assertRaises(ValueError):ac.validate_measurements(self.f.iloc[:-1],self.p,cfg())
    def test_grid_duplicate_same_count(self):
        x=self.f.copy();x.iloc[-1]=x.iloc[0]
        with self.assertRaisesRegex(ValueError,'Duplicate'):ac.validate_measurements(x,self.p,cfg())
    def test_wrong_fork_same_count(self):
        x=self.f.copy();x.loc[0,'fork_id']=4
        with self.assertRaisesRegex(ValueError,'grid'):ac.validate_measurements(x,self.p,cfg())
    def test_nonfinite_or_negative_timings(self):
        for val in [float('nan'),float('inf'),0,-1]:
            x=self.f.copy();x.loc[0,'solver_time_sec']=val
            with self.subTest(val=val),self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_boolean_not_measurement(self):
        x=self.f.astype({'vertices':object});x.loc[0,'vertices']=True
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_numeric_error_blocks(self):
        x=self.f.copy();x.loc[0,'error_bound_l1']=1e-3
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_uncertified_blocks(self):
        x=self.f.copy();x.loc[0,'certified']=False
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_ppr_wrong_source_blocks(self):
        x=self.f.copy();x.loc[x.algorithm.eq('ppr'),'source_id']=2
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_pr_must_be_global(self):
        x=self.f.copy();x.loc[0,'source_id']=1
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_fixed_work_required(self):
        x=self.f.copy();x.loc[0,'iterations']=79
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_case_metadata_constant(self):
        x=self.f.copy();x.loc[0,'vertices']=11
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_unknown_algorithm_blocks(self):
        x=self.f.copy();x.loc[0,'algorithm']='new'
        with self.assertRaises(ValueError):ac.validate_measurements(x,self.p,cfg())
    def test_invalid_protocol_count(self):
        for val in [True,0,-1,None]:
            p=dict(self.p,planned_forks=val)
            with self.assertRaises(ValueError):ac.validate_measurements(self.f,p,cfg())
    def test_outlier_retained_and_mean_differs_median(self):
        self.f.loc[0,'solver_time_sec']=80
        s,b,d=ac.summarize_measurements(self.f,self.p,cfg());r=s[s.algorithm.eq('pagerank')].iloc[0]
        self.assertTrue(r.precision_warning);self.assertGreater(r.mean_sec,r.median_sec)
        self.assertEqual(len(d),len(self.f));self.assertEqual(d.solver_time_sec.max(),80)
        self.assertTrue(d.row_retained.all());self.assertEqual(s.rows_removed.sum(),0)
    def test_three_jvms_no_conditional_interval(self):
        s,b,d=ac.summarize_measurements(self.f,self.p,cfg())
        self.assertTrue(s.conditional_fork_mean_t95_low_sec.isna().all())
    def test_five_jvm_interval_is_on_means_not_rounds(self):
        f,p=measurements(5,3);s,b,d=ac.summarize_measurements(f,p,cfg())
        self.assertEqual(len(b),10);self.assertTrue(s.conditional_fork_mean_t95_low_sec.notna().all())
        self.assertFalse(s.independent_rounds_assumed.any())
    def test_recompute_old_summary(self):
        s,_,_=ac.summarize_measurements(self.f,self.p,cfg());old=s.rename(columns={'cv_pct_all_rows':'cv_pct'})
        self.assertTrue(ac.check_summary_consistency(s,old))
    def test_tampered_old_summary_rejected(self):
        s,_,_=ac.summarize_measurements(self.f,self.p,cfg());old=s.rename(columns={'cv_pct_all_rows':'cv_pct'}).copy()
        old.loc[0,'median_sec']+=1
        with self.assertRaises(ValueError):ac.check_summary_consistency(s,old)
    def test_warning_count_cannot_be_hidden(self):
        self.f.loc[0,'solver_time_sec']=80;s,_,_=ac.summarize_measurements(self.f,self.p,cfg())
        with self.assertRaises(ValueError):report.validate_gate_vs_rows(gate(),s)
    def test_roundtrip_csv_same_cv(self):
        s,_,_=ac.summarize_measurements(self.f,self.p,cfg())
        f=pd.read_csv(io.StringIO(self.f.to_csv(index=False)),float_precision='round_trip')
        again,_,_=ac.summarize_measurements(f,self.p,cfg());pd.testing.assert_frame_equal(s,again)


class DesignTests(unittest.TestCase):
    def setUp(self):self.d=design_fixture()
    def test_synthetic_design_fixture(self):self.assertEqual(fm.validate_design(self.d)['primary_source_key'],'1:0:2:1')
    def test_no_unknown_fields(self):
        self.d['cv_override']=100
        with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_primary_must_be_declared_first(self):
        self.d['benchmark_source_keys']=['3626:12:13:1']
        with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_no_duplicate_sources(self):
        self.d['benchmark_source_keys']*=2
        with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_parent_id_not_segment(self):
        self.d['benchmark_source_keys']=['3626'];self.d['primary_source_key']='3626'
        with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_no_auto_retry(self):
        for v in [1,True,'0']:
            self.d['automatic_retries']=v
            with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_no_causal_or_ground_truth_claim(self):
        for k in ['model_claim','traffic_claim','timing_interpretation']:
            d=copy.deepcopy(self.d);d[k]='APPROVED'
            with self.assertRaises(ValueError):fm.validate_design(d)
    def test_explicit_timezone(self):
        self.d['raw_end']='2026-11-12'
        with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_inverted_window(self):
        self.d['raw_end']=self.d['raw_start']
        with self.assertRaises(ValueError):fm.validate_design(self.d)
    def test_formal_plan_not_five_source_expansion(self):
        opts=run_project.profile_overrides('formal')
        self.assertEqual((opts['benchmark_forks'],opts['benchmark_repeats']), (5,3))
        self.assertEqual(opts['sample_seeds'],[42,2026]);self.assertEqual(opts['benchmark_partitions'],[2])
    def test_explore_profile_unchanged(self):self.assertEqual(run_project.profile_overrides('explore'),{})
    def test_formal_analysis_separates_timing(self):
        o=fm.overrides_for(self.d);self.assertFalse(o['benchmark_enabled']);self.assertEqual(o['raw_end'],self.d['raw_end'])
    def test_formal_benchmark_keeps_explicit_policy(self):
        o=fm.overrides_for(self.d,benchmark=True)
        self.assertTrue(o['benchmark_enabled']);self.assertEqual(o['r18_suite_timing_policy'],'collect_all_valid')


class FormalIntegrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix='r19_synthetic_');self.base=Path(self.tmp.name)
        self.root=self.base/'project';self.root.mkdir();self.folder=self.root/'results';self.folder.mkdir()
        self.data=self.base/'data';self.data.mkdir()
        for p in ROOT.iterdir():
            if p.is_file():shutil.copyfile(p,self.root/p.name)
        self.d=design_fixture();self.d['data_dir']=str(self.data)
        (self.root/'FORMAL_DESIGN.json').write_text(json.dumps(self.d),encoding='utf-8')
        for name in ['vertices.csv','edges.csv','core_scope.csv','mapping.csv','mapping_qa.csv','master_core_N225_v2_logical.csv','roads_reference.geojson.gz']:
            (self.data/name).write_text('SYNTHETIC FIXTURE\n',encoding='utf-8')
        self.patches=[patch.object(fm,'require_release',return_value={'verified':True}),
                      patch('local_paths.check_inputs',return_value={})]
        for p in self.patches:p.start()
    def tearDown(self):
        for p in self.patches:p.stop()
        self.tmp.cleanup()
    def freeze(self):return fm.freeze(self.root)
    def test_freeze_uses_only_results_flat(self):
        before={str(x.relative_to(self.root)) for x in self.root.rglob('*') if x.is_dir()}
        self.freeze();after={str(x.relative_to(self.root)) for x in self.root.rglob('*') if x.is_dir()}
        self.assertEqual(before,after);self.assertTrue((self.folder/fm.PROTOCOL).is_file())
    def test_freeze_idempotent_no_rewrite(self):
        a=self.freeze();before=(self.folder/fm.PROTOCOL).read_bytes();b=self.freeze()
        self.assertEqual(a['protocol_id'],b['protocol_id']);self.assertEqual(before,(self.folder/fm.PROTOCOL).read_bytes())
    def test_code_change_after_freeze_blocks(self):
        self.freeze();p=self.root/'r19_acceptance.py';p.write_text(p.read_text(encoding='utf-8')+'\n# mutation\n',encoding='utf-8')
        with self.assertRaisesRegex(RuntimeError,'changed after freeze'):fm.read_protocol(self.root)
    def test_config_change_after_freeze_blocks(self):
        self.freeze();p=self.root/'config.json';o=json.loads(p.read_text(encoding='utf-8'));o['top_k']=21;p.write_text(json.dumps(o),encoding='utf-8')
        with self.assertRaises(RuntimeError):fm.read_protocol(self.root)
    def test_design_change_after_freeze_blocks(self):
        self.freeze();self.d['raw_end']='2026-11-12T00:00:00+07:00';(self.root/'FORMAL_DESIGN.json').write_text(json.dumps(self.d),encoding='utf-8')
        with self.assertRaises(RuntimeError):fm.read_protocol(self.root)
    def test_package_version_change_blocks(self):
        self.freeze()
        with patch.object(fm,'runtime_identity',return_value={'python':'changed'}),self.assertRaisesRegex(RuntimeError,'versions'):
            fm.read_protocol(self.root)
    def test_reference_bytes_change_blocks(self):
        self.freeze();(self.data/'mapping.csv').write_text('changed',encoding='utf-8')
        with self.assertRaisesRegex(RuntimeError,'Reference'):fm.read_protocol(self.root)
    def test_notebook_outputs_can_be_saved(self):
        self.freeze();p=self.root/'Official_Run_R19.ipynb';nb=json.loads(p.read_text(encoding='utf-8'))
        c=next(x for x in nb['cells'] if x['cell_type']=='code');c['execution_count']=8
        c['outputs']=[{'output_type':'stream','name':'stdout','text':['saved output\n']}]
        p.write_text(json.dumps(nb),encoding='utf-8');fm.read_protocol(self.root)
    def test_old_results_cannot_be_relabelled_formal(self):
        (self.folder/'run_manifest.json').write_text('{}',encoding='utf-8')
        with self.assertRaisesRegex(RuntimeError,'clean R19'):self.freeze()
    def test_wrong_protocol_digest_blocks(self):
        self.freeze();(self.folder/fm.DIGEST).write_text('0'*64,encoding='utf-8')
        with self.assertRaises(ValueError):fm.read_protocol(self.root)
    def test_concurrent_lock_blocks(self):
        (self.folder/fm.LOCK).write_text('123',encoding='utf-8')
        with self.assertRaises(RuntimeError):self.freeze()
    def test_existing_results_subfolder_refused(self):
        (self.folder/'nested').mkdir()
        with self.assertRaises(ValueError):fm.freeze(self.root)
    def test_cv_raise_not_allowed_in_formal_plan(self):
        p=self.root/'config.json';c=json.loads(p.read_text(encoding='utf-8'));c['timing_cv_warning_pct']=50;p.write_text(json.dumps(c),encoding='utf-8')
        with self.assertRaisesRegex(ValueError,'CV'):self.freeze()
    def test_solver_tolerance_not_weakened(self):
        p=self.root/'config.json';c=json.loads(p.read_text(encoding='utf-8'));c['target_l1_error']=1e-3;p.write_text(json.dumps(c),encoding='utf-8')
        with self.assertRaisesRegex(ValueError,'L1'):self.freeze()
    def test_no_benchmark_before_analysis(self):
        self.freeze()
        with self.assertRaisesRegex(RuntimeError,'analysis first'):fm.benchmark(self.root)
    def test_analysis_success_and_safe_second_call(self):
        self.freeze()
        def fake(root,overrides):
            value={'state':'COMPLETED_WITH_DATA_QUALIFICATIONS','run_id':'synthetic-main',
                'input_output_guard':{'passed':True},'r19_formal_protocol':overrides['r19_protocol_binding'],
                'r16_segment_analysis':{'status':'NUMERICALLY_VALIDATED_SEGMENT_EXPERIMENT'}}
            pa.write_json(self.folder,'run_manifest.json',value);return value
        with patch.object(run_project,'run',side_effect=fake) as r:
            a=fm.analyze(self.root);b=fm.analyze(self.root)
        self.assertEqual(r.call_count,1);self.assertEqual(b['status'],'ALREADY_COMPLETED_NOT_RERUN')
    def test_analysis_failure_preserved_no_retry(self):
        self.freeze()
        with patch.object(run_project,'run',side_effect=RuntimeError('synthetic error')):
            with self.assertRaisesRegex(RuntimeError,'synthetic'):fm.analyze(self.root)
        ledger=fm.read_json(self.folder/fm.LEDGER);self.assertEqual(ledger['stages']['analysis']['state'],'FAILED')
        with patch.object(run_project,'run') as r:
            with self.assertRaisesRegex(RuntimeError,'no automatic restart'):fm.analyze(self.root)
            r.assert_not_called()
    def test_ledger_exists_before_project_scan(self):
        self.freeze();observed=[]
        def fake(root,overrides):
            before=(self.folder/fm.LEDGER).read_bytes();observed.append(fm.read_json(self.folder/fm.LEDGER)['stages']['analysis']['state'])
            p=run_project.Project(root,overrides)
            self.assertIn(fm.LEDGER,p.files_before);self.assertIn(fm.LOCK,p.files_before)
            self.assertEqual(before,(self.folder/fm.LEDGER).read_bytes())
            raise RuntimeError('stop synthetic test before Spark')
        with patch.object(run_project,'run',side_effect=fake):
            with self.assertRaises(RuntimeError):fm.analyze(self.root)
        self.assertEqual(observed,['RUNNING'])
    def test_preflight_block_does_not_consume_measurement_attempt(self):
        self.freeze();p,binding=fm.read_protocol(self.root);l=fm.load_ledger(self.folder,p['protocol_id'])
        main={'r19_formal_protocol':binding};pa.write_json(self.folder,'run_manifest.json',main)
        l['stages']['analysis']={'state':'RUNNING'};fm.finish_stage(self.folder,l,'analysis','run_manifest.json')
        with patch('r10_environment.preflight',return_value={'admitted':False,'issues':['ON_BATTERY']}),patch('r17_suite.run_suite') as runner:
            r=fm.benchmark(self.root);runner.assert_not_called()
        self.assertEqual(r['measurements'],0);self.assertNotIn('benchmark',fm.read_json(self.folder/fm.LEDGER)['stages'])
    def test_completed_ledger_artifact_tamper_blocks(self):
        self.freeze();l=fm.read_json(self.folder/fm.LEDGER)
        pa.write_json(self.folder,'run_manifest.json',{'run_id':'x'});l['stages']['analysis']={}
        fm.finish_stage(self.folder,l,'analysis','run_manifest.json');(self.folder/'run_manifest.json').write_text('{}',encoding='utf-8')
        with self.assertRaises(ValueError):fm.completed_stage(self.folder,l,'analysis')

    def synthetic_analysis(self):
        self.freeze()
        def fake(root,overrides):
            protocol,_=fm.read_protocol(root)
            pa.outpath(self.folder,'analysis_fixture.txt').write_text('synthetic only\n',encoding='utf-8')
            value={'state':'COMPLETED_WITH_DATA_QUALIFICATIONS','run_id':'synthetic-main',
                'patch_version':release.VERSION,'r19_execution_identity':protocol['execution_identity'],
                'input_output_guard':{'passed':True},'r19_formal_protocol':overrides['r19_protocol_binding'],
                'stages':{k:'PASS' for k in ['input_validation','real_checkpoint_equivalence','real_spark_selftest','rank_and_independent_audit']},
                'r16_segment_analysis':{'status':'NUMERICALLY_VALIDATED_SEGMENT_EXPERIMENT','model_id':'synthetic-model',
                    'topk_certification':{'tested_jobs':1,'membership_certified':1,'order_certified':0,'boundary_unresolved':0},
                    'traffic':{'status':'EXPLORATORY_SECONDARY_ASSOCIATION'}},
                'r17_segment_traffic':{'statistics_consistency':{'status':'VERIFIED_SAME_COHORT_AND_ARITHMETIC','rows':3}},
                'outputs':{'analysis_fixture.txt':{'bytes':(self.folder/'analysis_fixture.txt').stat().st_size,'sha256':pa.digest(self.folder/'analysis_fixture.txt')}}}
            pa.write_json(self.folder,'run_manifest.json',value);return value
        with patch.object(run_project,'run',side_effect=fake):fm.analyze(self.root)
    def fake_suite(self,root,opts,source_keys,compare_diagnostics=False,*,slow=False,invalid=False):
        from r18_protocol import source_snapshot
        protocol,_=fm.read_protocol(root)
        f,p=measurements(5,3)
        if slow:f.loc[0,'solver_time_sec']=80
        sm,_,_=ac.summarize_measurements(f,p,cfg());old=sm.rename(columns={'cv_pct_all_rows':'cv_pct'})
        warning=bool(sm.precision_warning.any());g=gate(not warning,len(f));g['timing_warning_configurations']=int(sm.precision_warning.sum())
        if invalid:g['environment_qualified']=False
        config=run_project.load_config(root,opts);config.update(r17_benchmark_source_key=source_keys[0])
        p['benchmark_ppr_source_key']=source_keys[0]
        logical={'benchmark_runs.csv':'synthetic_runs.csv','benchmark_summary.csv':'synthetic_summary.csv'}
        pa.write_csv(self.folder,logical['benchmark_runs.csv'],f);pa.write_csv(self.folder,logical['benchmark_summary.csv'],old)
        a={'state':'BENCHMARK_ONLY_COMPLETED','run_id':'synthetic-attempt','config':config,
            'patch_version':release.VERSION,'r19_formal_protocol':opts['r19_protocol_binding'],
            'r19_execution_identity':protocol['execution_identity'],'analysis_parent_run_id':'synthetic-main',
            'graph_model':{'model_id':'synthetic-model'},'benchmark_protocol':p,'benchmark_measurement_gate':g,
            'input_output_guard':{'passed':True},'logical_files':logical,
            'outputs':{n:{'bytes':(self.folder/n).stat().st_size,'sha256':pa.digest(self.folder/n)} for n in logical.values()}}
        pa.write_json(self.folder,'synthetic_attempt.json',a)
        record={'manifest':'synthetic_attempt.json','bytes':(self.folder/'synthetic_attempt.json').stat().st_size,
            'sha256':pa.digest(self.folder/'synthetic_attempt.json'),'run_id':'synthetic-attempt','source_key':source_keys[0],
            'source_id':1,'process_mode':'off','identity_verified':True,'qualified':not warning and not invalid,
            'measurement_status':g['status']}
        if invalid:
            # Match the inherited gate hierarchy for a hard environment failure.
            a['benchmark_measurement_gate'].update(status='UNQUALIFIED_ENVIRONMENT',performance_claim_ready=False)
            record.update(measurement_status='UNQUALIFIED_ENVIRONMENT',qualified=False)
            pa.write_json(self.folder,'synthetic_attempt.json',a)
            record.update(bytes=(self.folder/'synthetic_attempt.json').stat().st_size,sha256=pa.digest(self.folder/'synthetic_attempt.json'))
        s={'version':release.VERSION,'suite_id':'synthetic-suite','analysis_parent_run_id':'synthetic-main',
            'model_id':'synthetic-model','main_manifest_sha256':pa.digest(self.folder/'run_manifest.json'),
            'status':'STOPPED_UNQUALIFIED_ATTEMPT' if invalid else 'COMPLETED_WITH_TIMING_WARNINGS' if warning else 'COMPLETED_QUALIFIED_LOCAL_SOURCE_SUITE',
            'collection_complete':not invalid,'all_cases_qualified':not warning and not invalid,
            'planned_configuration':config,'code_configuration_binding':source_snapshot(root),
            'predeclared_cases':[{'source_key':source_keys[0],'source_id':1,'process_mode':'off'}],
            'attempts':[record],'summary_outputs':{}}
        sn='r17suite_synthetic-suite_manifest.json';pa.write_json(self.folder,sn,s)
        pa.write_json(self.folder,'r17_benchmark_suite_latest.json',{'manifest':sn,'bytes':(self.folder/sn).stat().st_size,
            'sha256':pa.digest(self.folder/sn),'suite_id':s['suite_id'],'status':s['status']})
        pa.write_json(self.folder,'benchmark_only_latest.json',record)
        return s
    def run_synthetic_benchmark(self,slow=False,invalid=False):
        from functools import partial
        with patch('r10_environment.preflight',return_value={'admitted':True}),patch('r17_suite.run_suite',side_effect=partial(self.fake_suite,slow=slow,invalid=invalid)):
            return fm.benchmark(self.root)
    def test_formal_workflow_warning_keeps_strict_false(self):
        self.synthetic_analysis();r=self.run_synthetic_benchmark(slow=True)
        self.assertEqual(r['status'],'COLLECTION_COMPLETE_FOR_DESCRIPTIVE_REPORT');self.assertFalse(r['strict_all_precise'])
        out=report.write_report(self.root)
        self.assertTrue(out['completion']['ready_for_declared_scope']);self.assertFalse(out['timing']['strict_all_precise'])
        self.assertFalse(out['completion']['ready_for_unqualified_real_road_claims'])
    def test_formal_benchmark_completed_never_repeated(self):
        self.synthetic_analysis();self.run_synthetic_benchmark()
        with patch('r17_suite.run_suite') as runner:
            r=fm.benchmark(self.root);runner.assert_not_called()
        self.assertEqual(r['status'],'ALREADY_COMPLETED_NOT_RERUN')
    def test_hard_environment_cannot_become_descriptive(self):
        self.synthetic_analysis();r=self.run_synthetic_benchmark(invalid=True)
        self.assertEqual(r['status'],'STOPPED_TECHNICAL_OR_ENVIRONMENT')
        out=report.write_report(self.root)
        self.assertFalse(out['completion']['ready_for_declared_scope']);self.assertFalse(out['timing']['descriptive_reportable'])
    def test_report_regeneration_does_not_form_cycle(self):
        self.synthetic_analysis();self.run_synthetic_benchmark(slow=True)
        a=report.write_report(self.root);b=report.write_report(self.root)
        self.assertEqual(a,b);self.assertNotIn('r19_final_report.json',b['input_artifacts'])
    def test_collector_includes_verified_formal_and_report_files(self):
        import r18_evidence
        self.synthetic_analysis();self.run_synthetic_benchmark();report.write_report(self.root)
        inv=r18_evidence.inventory(self.root)
        for n in [*report.REPORT_FILES,'r19_report_manifest.json',fm.PROTOCOL,fm.LEDGER]:self.assertIn(n,inv['files'])
    def test_changed_report_rejected_by_collector(self):
        import r18_evidence
        self.synthetic_analysis();self.run_synthetic_benchmark();report.write_report(self.root)
        (self.folder/'r19_final_report.md').write_text('tamper',encoding='utf-8')
        with self.assertRaises(ValueError):r18_evidence.inventory(self.root)
    def test_export_after_report_keeps_original_verdict(self):
        import r18_evidence,zipfile
        self.synthetic_analysis();self.run_synthetic_benchmark(slow=True);report.write_report(self.root)
        original=(self.folder/'synthetic_attempt.json').read_bytes()
        zpath=r18_evidence.collect(self.root,max_bytes='auto')
        self.assertEqual(original,(self.folder/'synthetic_attempt.json').read_bytes())
        with zipfile.ZipFile(zpath) as z:
            a=json.loads(z.read('synthetic_attempt.json'))
            self.assertEqual(a['benchmark_measurement_gate']['status'],'UNQUALIFIED_TIMING')
            self.assertIn('r19_final_report.md',z.namelist());self.assertIsNone(z.testzip())
    def test_report_refuses_changed_raw_timing_table(self):
        self.synthetic_analysis();self.run_synthetic_benchmark()
        (self.folder/'synthetic_runs.csv').write_text('tamper',encoding='utf-8')
        with self.assertRaises(ValueError):report.write_report(self.root)
    def test_analysis_controller_ledger_not_sealed_as_run_output(self):
        self.freeze()
        def fake(root,overrides):
            p=run_project.Project(root,overrides);p.status['state']='COMPLETED_WITH_DATA_QUALIFICATIONS'
            p.status['r16_segment_analysis']={'status':'NUMERICALLY_VALIDATED_SEGMENT_EXPERIMENT'}
            p.finish();return p.status
        with patch.object(run_project,'run',side_effect=fake):fm.analyze(self.root)
        m=fm.read_json(self.folder/'run_manifest.json')
        self.assertNotIn(fm.LEDGER,m['outputs']);self.assertNotIn(fm.LOCK,m['outputs'])
        self.assertTrue(m['input_output_guard']['passed'])


class ReportAndReleaseTests(unittest.TestCase):
    def test_no_history_promoted(self):
        with tempfile.TemporaryDirectory() as t:
            root=Path(t);(root/'results').mkdir()
            r=report.formal_binding_report(root,{'folder':root/'results','main':{},'suite':{}})
            self.assertFalse(r['verified']);self.assertIn('NOT_A_NEW',r['status'])
    def test_empty_analysis_never_passes(self):
        r=report.analysis_check({});self.assertFalse(r['numerical_segment_objectives_met']);self.assertFalse(r['exploratory_association_available'])
    def test_execution_identity_contains_watchdog_bytes(self):
        r=release.execution_identity(ROOT)
        self.assertEqual(r['runtime_files_sha256']['r18_deadline.py'],pa.digest(ROOT/'r18_deadline.py'))
        self.assertTrue(r['exporter_version_is_not_execution_version'])
    def test_solver_unchanged_known_hash(self):
        self.assertEqual(pa.digest(ROOT/'GraphXJob.scala'),'e7805bded22e70086376d45017606d4d272943798e3456f06189d8c86c54608d')
    def test_cli_help_fresh_process(self):
        for module in ['r19_formal.py','r19_report.py']:
            p=subprocess.run([sys.executable,'-B',str(ROOT/module),'--help'],capture_output=True,text=True,timeout=30)
            self.assertEqual(p.returncode,0,p.stderr)
    def test_official_notebook_valid_syntax(self):
        nb=json.loads((ROOT/'Official_Run_R19.ipynb').read_text(encoding='utf-8'))
        for i,c in enumerate(nb['cells']):
            if c['cell_type']=='code':compile(''.join(c['source']),f'cell{i}','exec')
    def test_runtime_identity_not_just_exporter(self):
        x=release.runtime_identity();self.assertIn('python',x);self.assertIn('numpy',x['packages']);self.assertIn('executable',x)


if __name__=='__main__':unittest.main()
