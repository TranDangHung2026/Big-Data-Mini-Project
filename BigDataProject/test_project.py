"""Executable tests; no Spark required here. Real GraphX self-test is also mandatory in --run."""
import sys
sys.dont_write_bytecode=True
import unittest, tempfile, json, shutil
from pathlib import Path
import numpy as np
import pandas as pd
import project_analysis as pa
from run_project import batch_command,load_config

class GraphTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.p=Path(self.temp.name)
        self.v=self.p/'v.csv';self.e=self.p/'e.csv'
        pd.DataFrame({'vertex_id':[11,22,33,44,55,66],'osm_feature_id':['a','b','c','d','e','f']}).to_csv(self.v,index=False)
        pd.DataFrame([(11,22),(11,33),(22,33),(33,44),(44,44)],columns=['src_id','dst_id']).to_csv(self.e,index=False)
        self.g=pa.Snapshot(self.v,self.e)
    def tearDown(self):self.temp.cleanup()
    def test_mass_pr(self):self.assertAlmostEqual(self.g.reference().sum(),1,places=11)
    def test_mass_ppr(self):self.assertAlmostEqual(self.g.reference(source=11).sum(),1,places=11)
    def test_dangling_source(self):
        p=self.g.reference(source=55);self.assertEqual(p[self.g.index[55]],1);self.assertEqual(np.count_nonzero(p),1)
    def test_disconnected_ppr_zero(self):
        p=self.g.reference(source=11);self.assertEqual(p[self.g.index[55]],0);self.assertEqual(p[self.g.index[66]],0)
    def test_dense_linear_system_pr(self):self.dense_check(None)
    def test_dense_linear_system_ppr(self):self.dense_check(11)
    def dense_check(self,src):
        q=self.g.teleport(src);pt=self.g.transition_transpose.toarray()
        for j in np.where(self.g.degree==0)[0]:pt[:,j]=q
        exact=np.linalg.solve(np.eye(len(q))-.85*pt,.15*q)
        np.testing.assert_allclose(self.g.reference(source=src),exact,atol=2e-12,rtol=0)
    def test_error_bound(self):
        p=self.g.teleport();reference=self.g.reference()
        for _ in range(20):
            bound=self.g.residual(p,.15)[2]
            self.assertLessEqual(np.abs(p-reference).sum(),bound+2e-12)
            p=self.g.transform(p,.15)
    def test_bfs_connected_prefixes(self):
        order=self.g.bfs(11,42)
        for n in range(2,len(order)+1):
            selected=set(order[:n]);edges=self.g.edges
            adjacency={x:set(edges.loc[(edges.src_id==x)&edges.dst_id.isin(selected),'dst_id']) for x in selected}
            seen={11};todo=[11]
            while todo:
                for y in adjacency[todo.pop()]-seen:seen.add(y);todo.append(y)
            self.assertEqual(seen,selected)
    def test_bfs_deterministic(self):np.testing.assert_array_equal(self.g.bfs(11,42),self.g.bfs(11,42))
    def test_missing_source(self):
        with self.assertRaises(ValueError):self.g.bfs(999)
    def test_duplicate_vertices(self):
        pd.DataFrame({'vertex_id':[11,11]}).to_csv(self.v,index=False)
        with self.assertRaises(ValueError):pa.Snapshot(self.v,self.e)
    def test_unknown_edge(self):
        pd.DataFrame({'src_id':[11],'dst_id':[999]}).to_csv(self.e,index=False)
        with self.assertRaises(ValueError):pa.Snapshot(self.v,self.e)
    def test_duplicate_edge(self):
        pd.DataFrame({'src_id':[11,11],'dst_id':[22,22]}).to_csv(self.e,index=False)
        with self.assertRaises(ValueError):pa.Snapshot(self.v,self.e)
    def test_reject_decimal_id(self):
        with self.assertRaises(ValueError):pa.integer_column(pd.DataFrame({'id':['1.0']}),'id')
    def test_reject_overflow(self):
        with self.assertRaises(ValueError):pa.integer_column(pd.DataFrame({'id':[str(2**63)]}),'id')
    def test_benchmark_nested_samples(self):
        cases,details=pa.prepare_samples(self.g,self.p,11,[.5,1.0],[42],[2],1)
        self.assertEqual(len(cases),2)
        sets=[set(pd.read_csv(x).vertex_id) for x in cases.vertices_path]
        self.assertTrue(sets[0]<=sets[1]);self.assertEqual(len(sets[1]),4)
        self.assertTrue((details.vertices==details.reachable_from_source).all())
    def test_sample_degenerate_refused(self):
        with self.assertRaises(ValueError):pa.prepare_samples(self.g,self.p,55,[1],[42],[2],2)
    def test_flat_json(self):
        pa.write_json(self.p,'test.json',{'a':np.int64(1),'b':float('nan')})
        self.assertEqual(json.loads((self.p/'test.json').read_text(encoding='utf-8')),{'a':1,'b':None})
        self.assertTrue(all(p.is_file() for p in self.p.iterdir()))
    def test_reject_nested_output(self):
        with self.assertRaises(ValueError):pa.write_json(self.p,'dir/x.json',{})
    def test_csv_unicode(self):
        frame=pd.DataFrame({'road':['Nguyễn, Trãi','A "B"']});pa.write_csv(self.p,'unicode.csv',frame)
        self.assertEqual(list(pd.read_csv(self.p/'unicode.csv').road),list(frame.road))
    def test_nan_rank_refused(self):
        with self.assertRaises(ValueError):self.g.residual(np.full(6,np.nan),.15)
    def test_negative_rank_refused(self):
        with self.assertRaises(ValueError):self.g.residual(np.full(6,-1),.15)
    def test_geometry_flag(self):
        self.g.vertices['geometry_wkt']='LINESTRING (106.0 10.0, 106.0001 10.0001)'
        self.g.vertices['geometry_edge_count']='50';self.g.vertices['geometry_total_length_m']='3000'
        self.assertEqual(len(pa.geometry_audit(self.g)),6)
    def test_traffic_heuristic_not_approved(self):
        report=self.traffic()
        self.assertEqual(report['status'],'EXPLORATORY_ONLY');self.assertFalse(report['manual_verified'])
        self.assertEqual(report['eligible_nodes'],3)
    def test_traffic_openlr_mismatch_blocks(self):
        report=self.traffic(mismatch=True);self.assertEqual(report['status'],'BLOCKED_NO_ELIGIBLE_MAPPING')
    def test_review_mapping_not_used(self):
        report=self.traffic(review=True);self.assertEqual(report['status'],'BLOCKED_NO_ELIGIBLE_MAPPING')
    def test_no_speed_duplication(self):
        self.traffic();df=pd.read_csv(self.p/'traffic_nodes.csv')
        self.assertFalse(df.node_id.duplicated().any());self.assertEqual(len(df),3)
    def traffic(self,mismatch=False,review=False):
        nodes=['n1','n2','n3'];lr=['lr1','lr2','lr3']
        m=pd.DataFrame({'node_id':['n1','n1','n2','n3'],'structural_vertex_id':[11,22,33,44],
            'osm_feature_id':['a','b','c','d'],'mapping_status':['REVIEW' if review else 'PASS_HEURISTIC']*4})
        q=pd.DataFrame({'node_id':nodes,'master_openlr':lr,'mapping_status':['PASS_HEURISTIC']*3,
            'matched_geometry_ratio':[1.0]*3,'ambiguous_geometry_ratio':[0.0]*3,'sequence_connectivity_ratio':[1.0]*3})
        master=pd.DataFrame({'node_id':nodes,'openlr':lr})
        s=pd.DataFrame({'segment_id':nodes,'openlr':['wrong']*3 if mismatch else lr,'mean_speed':[10,20,30],'n_observations':[100]*3})
        r=pd.DataFrame({'vertex_id':self.g.ids,'score':self.g.reference()})
        return pa.traffic_analysis(self.g,r,s,m,q,master,self.p)

    def fake_rank_output(self):
        rows=[]
        for alg,src in [('pagerank',None),('ppr',11)]:
            p=self.g.reference(source=src);key=alg if src is None else f'ppr_{src}'
            pd.DataFrame({'vertex_id':self.g.ids,'score':p,'score_graphx':p}).to_csv(self.p/(key+'_scores.csv'),index=False)
            top=pd.DataFrame({'vertex_id':self.g.ids,'score':p})
            if src is not None:top=top[top.vertex_id!=src]
            top=top[top.score>0].sort_values(['score','vertex_id'],ascending=[False,True]).head(3)
            top.insert(0,'rank',range(1,len(top)+1));top.to_csv(self.p/(key+'_topk.csv'),index=False)
            rows.append({'algorithm':alg,'source_id':'' if src is None else str(src),'residual_l1':self.g.residual(p,.15,src)[0]})
        pd.DataFrame(rows).to_csv(self.p/'rank_audit.csv',index=False)
    def test_independent_full_result_audit(self):
        self.fake_rank_output();report=pa.validate_rank_results(self.g,self.p,.15,1e-5,[11])
        self.assertEqual(len(report),2);self.assertTrue(all(x['passed'] for x in report))
    def test_independent_audit_rejects_wrong_scala_residual(self):
        self.fake_rank_output();a=pd.read_csv(self.p/'rank_audit.csv');a['residual_l1']=.5;a.to_csv(self.p/'rank_audit.csv',index=False)
        with self.assertRaises(ValueError):pa.validate_rank_results(self.g,self.p,.15,1e-5,[11])
    def test_independent_audit_rejects_incomplete_vector(self):
        self.fake_rank_output();f=self.p/'pagerank_scores.csv';a=pd.read_csv(f).iloc[:-1];a.to_csv(f,index=False)
        with self.assertRaises(ValueError):pa.validate_rank_results(self.g,self.p,.15,1e-5,[11])
    def test_independent_audit_rejects_wrong_top_order(self):
        self.fake_rank_output();f=self.p/'ppr_11_topk.csv';a=pd.read_csv(f).iloc[::-1];a.to_csv(f,index=False)
        with self.assertRaises(ValueError):pa.validate_rank_results(self.g,self.p,.15,1e-5,[11])
    def test_benchmark_summary_is_sample_std(self):
        rows=[]
        for i,t in enumerate([1.,2.,3.,4.,5.]):
            rows.append(dict(case_id='c',algorithm='ppr',repeat=i+1,solver_time_sec=t,scale=1,vertices=4,edges=5,
                partitions=2,iterations=80,sample_seed=42,certified=True,k_requested=3,k_returned=3,
                cached_rdds_before=2,cached_rdds_after=2))
        pd.DataFrame(rows).to_csv(self.p/'benchmark_runs.csv',index=False)
        report=pa.benchmark_summary(self.p);summary=pd.read_csv(self.p/'benchmark_summary.csv')
        self.assertAlmostEqual(summary.std_sec.iloc[0],np.std([1,2,3,4,5],ddof=1));self.assertEqual(report['cache_mismatches'],0)

class LauncherTests(unittest.TestCase):
    def test_windows_spaces(self):
        x=batch_command([r'C:\Program Files\Spark\bin\spark-submit.cmd','local[2]'],r'C:\Windows\System32\cmd.exe')
        self.assertIn('"local[2]"',x);self.assertIn('/v:off',x)
    def test_batch_expansion_refused(self):
        for arg in ['%PATH%','a!b','a"b','a\nb']:
            with self.assertRaises(ValueError):batch_command(['x.cmd',arg],'cmd.exe')
    def test_default_config(self):
        c=load_config(Path(__file__).resolve().parent);self.assertGreaterEqual(c['benchmark_repeats']*c['benchmark_forks'],6);self.assertGreaterEqual(c['benchmark_forks'],2)
    def test_unknown_config_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).resolve().parent,{'imaginary':123})
    def test_invalid_tolerance(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).resolve().parent,{'target_l1_error':-1})
    def test_invalid_cluster_mode(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).resolve().parent,{'master':'spark://host:7077'})



import data_quality as dq

class R3ContractsTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.p=Path(self.temp.name)
    def tearDown(self):self.temp.cleanup()
    def test_backslash_directory_refused(self):
        with self.assertRaises(ValueError):pa.outpath(self.p,r'dir\x.csv')
    def test_windows_drive_refused(self):
        with self.assertRaises(ValueError):pa.outpath(self.p,'C:x.csv')
    def test_epoch_requires_unit(self):
        with self.assertRaises(ValueError):dq.raw_timestamp('1792364400000000000')
    def test_explicit_nanosecond_epoch(self):
        self.assertEqual(dq.raw_timestamp('1792364400000000000','ns'),1792364400000000000)
    def test_naive_iso_refused(self):
        with self.assertRaises(ValueError):dq.raw_timestamp('2026-10-18T10:00:00')
    def test_iso_zone_equivalence(self):
        self.assertEqual(dq.raw_timestamp('2026-10-18T10:00:00+07:00'),dq.raw_timestamp('2026-10-18T03:00:00Z'))
    def test_explicit_naive_zone(self):
        self.assertEqual(dq.raw_timestamp('2026-10-18T10:00:00',naive_timezone='Asia/Ho_Chi_Minh'),dq.raw_timestamp('2026-10-18T03:00:00Z'))
    def master(self):
        return pd.DataFrame({'node_id':['a','b'],'openlr':['lr-a','lr-b'],'selection_design_signature':['version','version']})
    def raw(self,rows):
        frame=pd.DataFrame(rows,columns=['node_id','openlr','selection_design_signature','timestamp','speed_kmh'])
        frame.to_csv(self.p/'raw.csv',index=False)
        return dq.audit_raw(self.p/'raw.csv',self.master(),self.p)
    def test_raw_recompute(self):
        f,r=self.raw([('a','lr-a','version','2026-10-18T03:00:00Z','10'),('a','lr-a','version','2026-10-18T03:05:00Z','20')])
        self.assertEqual(f.mean_speed.iloc[0],15);self.assertEqual(f.n_observations.iloc[0],2)
        self.assertTrue(r['raw_observation_audit_passed']);self.assertFalse(r['acquisition_provenance_verified'])
    def test_raw_exact_duplicate_removed(self):
        row=('a','lr-a','version','2026-10-18T03:00:00Z','10')
        f,r=self.raw([row,row]);self.assertEqual(r['exact_duplicate_rows'],1);self.assertEqual(f.n_observations.iloc[0],1)
    def test_raw_conflict_invalidates_entire_key(self):
        f,r=self.raw([('a','lr-a','version','2026-10-18T03:00:00Z','10'),('a','lr-a','version','2026-10-18T03:00:00Z','20'),('b','lr-b','version','2026-10-18T03:00:00Z','30')])
        self.assertEqual(list(f.node_id),['b']);self.assertEqual(r['conflicting_keys_removed'],1)
    def test_raw_bad_identity_rejected(self):
        f,r=self.raw([('a','wrong','version','2026-10-18T03:00:00Z','10'),('b','lr-b','version','2026-10-18T03:00:00Z','30')])
        self.assertEqual(list(f.node_id),['b']);self.assertEqual(r['invalid_identity_rows'],1)
    def test_raw_bad_version_rejected(self):
        f,r=self.raw([('a','lr-a','old','2026-10-18T03:00:00Z','10'),('b','lr-b','version','2026-10-18T03:00:00Z','30')])
        self.assertEqual(r['invalid_identity_rows'],1)
    def test_raw_bad_speed_rejected(self):
        f,r=self.raw([('a','lr-a','version','2026-10-18T03:00:00Z','NaN'),('b','lr-b','version','2026-10-18T03:00:00Z','30')])
        self.assertEqual(r['invalid_speed_rows'],1)
    def test_raw_no_data_is_not_verified(self):
        f,r=dq.audit_raw(None,self.master(),self.p);self.assertIsNone(f);self.assertFalse(r['raw_observation_audit_passed'])
    def test_explicit_raw_path_missing_raises(self):
        with self.assertRaises(FileNotFoundError):dq.audit_raw(self.p/'absent.csv',self.master(),self.p)
    def test_empty_valid_raw_raises(self):
        with self.assertRaises(ValueError):self.raw([('a','wrong','version','2026-10-18T03:00:00Z','10')])
    def test_raw_schema_strict(self):
        pd.DataFrame({'speed':[10]}).to_csv(self.p/'bad.csv',index=False)
        with self.assertRaises(ValueError):dq.audit_raw(self.p/'bad.csv',self.master(),self.p)
    def test_review_hash_bound(self):
        sel=pd.DataFrame({'node_id':['a'],'master_openlr':['lr-a']});context={'mapping_sha256':'hash'}
        dq.review_template(sel,context,self.p)
        r=pd.read_csv(self.p/'mapping_review_template.csv').fillna('');r['decision']='APPROVED'
        r['direction_verified']=True;r['segment_identity_verified']=True;r['reviewer']='Reviewer'
        r['reviewed_at']='2026-11-08T00:00:00Z';r['evidence']='review-record-1';r['mapping_sha256']='wrong'
        r.to_csv(self.p/'review.csv',index=False)
        with self.assertRaises(ValueError):dq.apply_review(sel,self.p/'review.csv',context,self.p)
    def test_review_no_boolean_shortcut(self):
        sel=pd.DataFrame({'node_id':['a'],'master_openlr':['lr-a']});context={'mapping_sha256':'hash'}
        dq.review_template(sel,context,self.p)
        r=pd.read_csv(self.p/'mapping_review_template.csv').fillna('');r['decision']='APPROVED'
        r.to_csv(self.p/'review.csv',index=False)
        with self.assertRaises(ValueError):dq.apply_review(sel,self.p/'review.csv',context,self.p)
    def test_review_valid_evidence_applied(self):
        sel=pd.DataFrame({'node_id':['a'],'master_openlr':['lr-a']});context={'mapping_sha256':'hash'}
        r=pd.DataFrame([dict(node_id='a',master_openlr='lr-a',decision='APPROVED',direction_verified=True,
            segment_identity_verified=True,reviewer='Reviewer',reviewed_at='2026-11-08T00:00:00Z',evidence='record1',**context)])
        r.to_csv(self.p/'review.csv',index=False)
        selected,report=dq.apply_review(sel,self.p/'review.csv',context,self.p)
        self.assertTrue(selected.manual_direction_verified.iloc[0]);self.assertEqual(report['approved_nodes'],1)
    def test_mismatch_report_unique_nodes(self):
        m=pd.DataFrame({'node_id':['a','a','b'],'structural_vertex_id':[1,2,3]})
        q=pd.DataFrame({'node_id':['a','b'],'master_openlr':['wrong','lr-b']})
        report=dq.node_identity_audit(m,q,self.master(),self.p)
        self.assertEqual(report['identity_mismatch_nodes'],1);self.assertEqual(report['identity_mismatch_mapping_rows'],2)
        self.assertEqual(report['automatic_identity_repairs'],0)
    def test_no_nested_results_from_raw(self):
        self.raw([('a','lr-a','version','2026-10-18T03:00:00Z','10')])
        self.assertFalse(any(p.is_dir() for p in self.p.iterdir()))

class R3DesignTests(unittest.TestCase):
    def cases(self):return pd.DataFrame({'case_id':[f'c{x}' for x in range(5)]})
    def test_schedule_complete(self):
        s=dq.make_schedule(self.cases(),3,1,2026);self.assertEqual(len(s),30)
        self.assertTrue(dq.validate_schedule(s,self.cases(),3,1))
    def test_schedule_each_round_all_cases(self):
        s=dq.make_schedule(self.cases(),4,1,2026)
        for _,g in s.groupby('repeat'):self.assertEqual(set(g.case_id),set(self.cases().case_id))
    def test_schedule_orders_change_by_round(self):
        s=dq.make_schedule(self.cases(),4,1,2026)
        orders=[tuple(g.drop_duplicates('case_id').case_id) for _,g in s.groupby('repeat')]
        self.assertGreater(len(set(orders)),1)
    def test_schedule_forks_distinct(self):
        a=dq.make_schedule(self.cases(),3,1,2026);b=dq.make_schedule(self.cases(),3,2,2026)
        self.assertNotEqual(list(a.case_id),list(b.case_id))
    def test_schedule_reproducible(self):
        pd.testing.assert_frame_equal(dq.make_schedule(self.cases(),3,1,2026),dq.make_schedule(self.cases(),3,1,2026))
    def test_schedule_duplicate_fails(self):
        s=dq.make_schedule(self.cases(),3,1,2026);s=pd.concat([s,s.iloc[[0]]])
        with self.assertRaises(ValueError):dq.validate_schedule(s,self.cases(),3,1)
    def test_schedule_missing_fails(self):
        s=dq.make_schedule(self.cases(),3,1,2026).iloc[:-1]
        with self.assertRaises(ValueError):dq.validate_schedule(s,self.cases(),3,1)
    def test_negative_seed_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).parent,{'sample_seeds':[-1]})
    def test_boolean_fork_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).parent,{'benchmark_forks':True})
    def test_checkpoint_order_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).parent,{'checkpoints':[40,20]})
    def test_unknown_time_unit_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).parent,{'raw_timestamp_unit':'guess'})
    def test_fork_summary_and_quartiles(self):
        with tempfile.TemporaryDirectory() as t:
            rows=[]
            for fork,xs in [(1,[1.,2.,3.]),(2,[8.,9.,20.])]:
                for rep,x in enumerate(xs,1):
                    rows.append(dict(fork_id=fork,case_id='c',algorithm='ppr',repeat=rep,solver_time_sec=x,
                        scale=1,vertices=4,edges=5,partitions=2,iterations=80,sample_seed=42,certified=True,
                        k_requested=3,k_returned=3,cached_rdds_before=4,cached_rdds_after=4))
            pd.DataFrame(rows).to_csv(Path(t)/'benchmark_runs.csv',index=False)
            info=pa.benchmark_summary(t);s=pd.read_csv(Path(t)/'benchmark_summary.csv').iloc[0]
            self.assertEqual(info['jvm_forks'],2);self.assertAlmostEqual(s.q25_sec,np.quantile([1,2,3,8,9,20],.25))
            self.assertTrue(s.timing_warning)

class R3GraphRegressionTests(GraphTests):
    # Only additional methods are loaded below; reuse fixtures without re-running inherited cases.
    def test_full_sample_seed_duplicates_collapsed(self):
        cases,details=pa.prepare_samples(self.g,self.p,11,[1.],[42,73],[2],1)
        self.assertEqual(len(cases),1);self.assertEqual(int(details.duplicate_sample.sum()),1)
    def test_short_topk_rejected(self):
        self.fake_rank_output();f=self.p/'pagerank_topk.csv';pd.read_csv(f).iloc[:-1].to_csv(f,index=False)
        with self.assertRaises(ValueError):pa.validate_rank_results(self.g,self.p,.15,1e-5,[11],top_k=3)
    def test_top_scores_tampering_rejected(self):
        self.fake_rank_output();f=self.p/'pagerank_topk.csv';x=pd.read_csv(f);x['score']=1.;x.to_csv(f,index=False)
        with self.assertRaises(ValueError):pa.validate_rank_results(self.g,self.p,.15,1e-5,[11],top_k=3)
    def test_core_separate_ranks(self):
        self.fake_rank_output();pa.validate_rank_results(self.g,self.p,.15,1e-5,[11],top_k=3)
        dq.export_core_rankings(self.g,self.p,{22,33,44},[11],2)
        x=pd.read_csv(self.p/'pagerank_core_topk.csv');self.assertEqual(list(x.core_rank),[1,2])
        self.assertIn('global_rank',x);self.assertTrue(x.score_scope.str.contains('core_filter_only').all())
    def test_scope_unknown_id_fails(self):
        pd.DataFrame({'vertex_id':[999],'in_core4d':[True]}).to_csv(self.p/'scope.csv',index=False)
        with self.assertRaises(ValueError):dq.core_ids(self.g,self.p/'scope.csv')
    def test_scope_invalid_boolean_fails(self):
        pd.DataFrame({'vertex_id':[11],'in_core4d':['maybe']}).to_csv(self.p/'scope.csv',index=False)
        with self.assertRaises(ValueError):dq.core_ids(self.g,self.p/'scope.csv')
    def test_structural_diagnostics_flat(self):
        r=pd.DataFrame({'vertex_id':self.g.ids,'score':self.g.reference()})
        dq.structural_bias_checks(self.g,r,{11,22,33},self.p)
        self.assertTrue((self.p/'structural_attribute_diagnostics.csv').is_file())

# Avoid duplicate inherited tests while retaining their fixture/helper methods.
for _name in list(GraphTests.__dict__):
    if _name.startswith('test_') and _name not in R3GraphRegressionTests.__dict__:
        setattr(R3GraphRegressionTests,_name,None)



class R3RunnerIntegrationTests(unittest.TestCase):
    """Test Python orchestration with a clearly SIMULATED Spark output producer.
    These tests are NOT evidence of Scala compilation or real Spark execution.
    """
    def setUp(self):
        from run_project import ROOT
        self.temp=tempfile.TemporaryDirectory();self.root=Path(self.temp.name)
        (self.root/'data').mkdir();(self.root/'results').mkdir()
        c=json.loads((ROOT/'config.json').read_text(encoding='utf-8'))
        c.update(shared_data_dir='',source_ids=[11],top_k=3,plots_enabled=False,benchmark_enabled=False,
                 sensitivity_enabled=True,traffic_statistics='data/statistics.csv',traffic_mode='snapshot',geometry_reference='',traffic_master='data/master.csv')
        (self.root/'config.json').write_text(json.dumps(c), encoding='utf-8')
        v=pd.DataFrame({'vertex_id':[11,22,33,44,55,66],'osm_feature_id':['a','b','c','d','e','f']})
        e=pd.DataFrame([(11,22),(11,33),(22,33),(33,44),(33,55),(44,44)],columns=['src_id','dst_id'])
        v.to_csv(self.root/'data/vertices.csv',index=False);e.to_csv(self.root/'data/edges.csv',index=False)
        pd.DataFrame({'vertex_id':[11,22,33,44],'in_core4d':[True]*4}).to_csv(self.root/'data/core_scope.csv',index=False)
        nodes=['n1','n2','n3'];lr=['lr1','lr2','lr3']
        pd.DataFrame({'node_id':nodes,'openlr':lr}).to_csv(self.root/'data/master.csv',index=False)
        pd.DataFrame({'node_id':nodes,'openlr':lr,'mean_speed':[10,20,30],'n_observations':[30]*3}).to_csv(self.root/'data/statistics.csv',index=False)
        pd.DataFrame({'node_id':nodes,'structural_vertex_id':[11,22,33],'osm_feature_id':['a','b','c'],'mapping_status':['PASS_HEURISTIC']*3}).to_csv(self.root/'data/mapping.csv',index=False)
        pd.DataFrame({'node_id':nodes,'master_openlr':lr,'mapping_status':['PASS_HEURISTIC']*3,'matched_geometry_ratio':[1.]*3,
            'ambiguous_geometry_ratio':[0.]*3,'sequence_connectivity_ratio':[1.]*3}).to_csv(self.root/'data/mapping_qa.csv',index=False)
    def tearDown(self):self.temp.cleanup()
    def fake_project(self,fail=False):
        from run_project import Project
        class Simulated(Project):
            def build(this):this.status['stages']['build']='SIMULATED_NOT_REAL_SPARK'
            def spark_selftest(this):this.status['stages']['real_spark_selftest']='SIMULATED_NOT_REAL_SPARK'
            def spark_benchmark_selftest(this):pass
            def spark_job(this,mode,options,log,output=None):
                if mode!='rank':raise AssertionError('Unexpected real runtime path in simulation')
                out=Path(output or this.results);graph=pa.Snapshot(options['vertices'],options['edges'])
                reset=float(options['reset']);sources=list(map(int,options['sources'].split(',')));audits=[];trace=[];cp=[]
                for alg,src in [('pagerank',None)]+[('ppr',s) for s in sources]:
                    key=alg if src is None else f'ppr_{src}';p=graph.reference(reset,src,tolerance=1e-13)
                    frame=pd.DataFrame({'vertex_id':graph.ids,'score':p,'score_graphx':p*(len(p) if src is None else 1)})
                    frame.to_csv(out/(key+'_scores.csv'),index=False)
                    top=frame[frame.score>0].sort_values(['score','vertex_id'],ascending=[False,True])
                    if src is not None:top=top[top.vertex_id!=src]
                    top=top.head(int(options['top-k']))[['vertex_id','score']].copy();top.insert(0,'rank',range(1,len(top)+1));top.to_csv(out/(key+'_topk.csv'),index=False)
                    from r5_audits import boundary_groups
                    ordered,groups=boundary_groups(frame,int(options['top-k']),src)
                    for i,row in ordered.iterrows():
                        if i<int(options['top-k']) or int(row.vertex_id) in groups['tied']:
                            cp.append(dict(algorithm_source=key,iterations=80,rank=i+1,vertex_id=int(row.vertex_id),score=float(row.score),selected_topk=i<int(options['top-k'])))
                    res,linf,bound=graph.residual(p,reset,src)
                    audits.append(dict(algorithm=alg,source_id='' if src is None else src,iterations=80,
                        residual_l1=res,residual_linf=linf,error_bound_l1=bound,certified=True,k_requested=int(options['top-k']),
                        k_returned=len(top),reset_probability=reset,target_l1=options['target']))
                    trace.append(dict(algorithm=alg,source_id='' if src is None else src,iterations=80,error_bound_l1=bound,target_l1=options['target']))
                pd.DataFrame(audits).to_csv(out/'rank_audit.csv',index=False)
                pd.DataFrame(trace).to_csv(out/'convergence.csv',index=False)
                pd.DataFrame(cp).to_csv(out/'checkpoint_topk.csv',index=False)
            def rank(this):
                super().rank()
                if fail:raise RuntimeError('deliberate test failure after rank')
        return Simulated(self.root)
    def test_orchestration_with_simulated_spark(self):
        result=self.fake_project().execute()
        self.assertEqual(result['state'],'COMPLETED_WITH_DATA_QUALIFICATIONS')
        self.assertEqual(result['unexpected_new_project_directories'],[])
        self.assertFalse(result['ready_for_official_claims'])
        self.assertTrue((self.root/'results/completion_report.md').is_file())
        self.assertTrue((self.root/'results/parameter_sensitivity.csv').is_file())
        self.assertTrue((self.root/'results/traffic_coverage_by_scope.csv').is_file())
        self.assertFalse((self.root/'results/.project_run.lock').exists())
    def test_failure_manifest_and_lock_cleanup(self):
        with self.assertRaises(RuntimeError):self.fake_project(fail=True).execute()
        result=json.loads((self.root/'results/run_manifest.json').read_text(encoding='utf-8'))
        self.assertEqual(result['state'],'FAILED');self.assertFalse((self.root/'results/.project_run.lock').exists())



class R3SafetyRegressionTests(unittest.TestCase):
    def test_boolean_flags_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).parent,{'sensitivity_enabled':'false'})
    def test_boolean_scale_refused(self):
        with self.assertRaises(ValueError):load_config(Path(__file__).parent,{'scales':[True]})
    def test_profile_explicit(self):
        from run_project import profile_overrides
        self.assertEqual(profile_overrides('explore'),{})
        self.assertEqual(profile_overrides('formal')['benchmark_forks'],5)
        with self.assertRaises(ValueError):profile_overrides('unknown')




class R4RawTests(unittest.TestCase):
    """Small synthetic fixtures test parser failure modes, not scientific results."""
    def setUp(self):
        import raw_pipeline as rp
        self.rp=rp;self.tmp=tempfile.TemporaryDirectory();self.p=Path(self.tmp.name)
        self.out=self.p/'out';self.out.mkdir();self.raw=self.p/'raw';self.raw.mkdir()
        self.master=pd.DataFrame([{'node_id':'n1','openlr':'LR1','selection_design_signature':'design','district':'A'},
                                  {'node_id':'n2','openlr':'LR2','selection_design_signature':'design','district':'A'}])
        self.cfg={'raw_max_rows':100,'raw_topology_version':'v2','raw_speed_unit':'KMPH','raw_min_confidence':.5}
    def tearDown(self):self.tmp.cleanup()
    def record(self,node='n1',speed=20,minute='00'):
        return {'node_id':node,'http_status':200,'request_timestamp':f'2026-11-08T12:{minute}:01+00:00',
          'body':{'flowSegmentData':{'currentSpeed':speed,'freeFlowSpeed':40,'confidence':.9,'roadClosure':False,
            'openlr':'LR1' if node=='n1' else 'LR2','coordinates':{'coordinate':[{'longitude':106.7,'latitude':10.7},{'longitude':106.701,'latitude':10.7}]}}}}
    def batch(self,name,records,minute='00',version='v2',committed=True):
        d=self.raw/name;d.mkdir()
        (d/'responses.jsonl').write_text('\n'.join(json.dumps(x) for x in records)+'\n',encoding='utf-8')
        if committed:(d/'COMMITTED.json').write_text(json.dumps({'topology_version':version,'batch_timestamp':f'2026-11-08T12:{minute}:00+00:00','committed_at':f'2026-11-08T12:{minute}:10+00:00','valid':len(records)}), encoding='utf-8')
        return d
    def audit(self):return self.rp.audit_batches(self.raw,self.master,self.out,self.cfg)
    def test_valid_stats_and_local_hour(self):
        self.batch('one',[self.record(),self.record('n2',30)]);frame,r,g=self.audit()
        self.assertEqual(r['valid_unique_observations'],2);self.assertEqual(len(g),2)
        self.assertIn('19:00:00+07:00',pd.read_csv(self.out/'raw_hourly_statistics.csv').local_hour.iloc[0])
        self.assertFalse(r['acquisition_provenance_verified']);self.assertNotIn('mean_speed_limit',frame)
    def test_duplicate_same_key_retained_once(self):
        x=self.record();self.batch('one',[x,x]);frame,r,_=self.audit()
        self.assertEqual(r['valid_unique_observations'],1);self.assertEqual(r['duplicate_identical_records'],1)
    def test_same_reading_different_time_retained(self):
        self.batch('one',[self.record()]);self.batch('two',[self.record(minute='05')],minute='05')
        frame,r,_=self.audit();self.assertEqual(r['valid_unique_observations'],2)
        self.assertEqual(frame.n_observations.iloc[0],2)
    def test_conflict_removes_entire_key(self):
        self.batch('one',[self.record(speed=20),self.record(speed=21),self.record('n2')]);f,r,_=self.audit()
        self.assertEqual(r['conflicting_keys_removed'],1);self.assertEqual(list(f.node_id),['n2'])
    def test_conflict_identical_third_cannot_restore(self):
        a=self.record();self.batch('one',[a,self.record(speed=21),a,self.record('n2')]);f,r,_=self.audit()
        self.assertEqual(list(f.node_id),['n2'])
    def test_other_version_not_mixed(self):
        self.batch('good',[self.record()]);self.batch('wrong',[self.record('n2')],version='v1')
        f,r,_=self.audit();self.assertEqual(list(f.node_id),['n1']);self.assertEqual(r['other_version_batches_skipped'],1)
    def test_uncommitted_skipped(self):
        self.batch('good',[self.record()]);self.batch('incomplete',[self.record('n2')],committed=False)
        f,r,_=self.audit();self.assertEqual(len(f),1);self.assertEqual(r['uncommitted_files_skipped'],1)
    def test_end_exclusive(self):
        self.batch('a',[self.record()]);self.batch('b',[self.record(minute='05')],minute='05')
        self.cfg['raw_end']='2026-11-08T12:05:00+00:00';f,r,_=self.audit();self.assertEqual(r['valid_unique_observations'],1)
    def test_bad_range_fails(self):
        self.cfg.update(raw_start='2026-11-09T00:00:00Z',raw_end='2026-11-08T00:00:00Z')
        with self.assertRaises(ValueError):self.audit()
    def test_empty_window_fails_not_fallback(self):
        self.batch('a',[self.record()],version='v1')
        with self.assertRaises(ValueError):self.audit()
    def test_all_rejected_fails_not_fallback(self):
        x=self.record();x['http_status']=500;self.batch('a',[x])
        with self.assertRaises(ValueError):self.audit()
    def test_bad_openlr_is_not_relabelled(self):
        x=self.record();x['body']['flowSegmentData']['openlr']='DIFFERENT'
        self.batch('a',[x,self.record('n2')]);f,r,_=self.audit()
        self.assertEqual(list(f.node_id),['n2']);self.assertEqual(r['rejected_rows'],1)
    def test_low_confidence_rejected(self):
        x=self.record();x['body']['flowSegmentData']['confidence']=.1
        self.batch('a',[x,self.record('n2')]);f,r,_=self.audit();self.assertEqual(len(f),1)
    def test_invalid_geometry_rejected(self):
        x=self.record();x['body']['flowSegmentData']['coordinates']={'coordinate':['bad','bad']}
        self.batch('a',[x,self.record('n2')]);f,r,_=self.audit();self.assertEqual(len(f),1)
    def test_bool_measurement_rejected(self):
        self.batch('a',[self.record(speed=True),self.record('n2')]);f,r,_=self.audit();self.assertEqual(len(f),1)
    def test_nonfinite_json_rejected(self):
        d=self.batch('a',[self.record('n2')]);f=d/'responses.jsonl'
        f.write_text(f.read_text(encoding='utf-8')+'{"bad": NaN}\n', encoding='utf-8');_,r,_=self.audit();self.assertEqual(r['rejected_rows'],1)
    def test_nonobject_json_rejected(self):
        self.batch('a',[[],self.record('n2')]);_,r,_=self.audit();self.assertEqual(r['rejected_rows'],1)
    def test_naive_timestamp_rejected(self):
        x=self.record();x['request_timestamp']='2026-11-08 12:00:01'
        self.batch('a',[x,self.record('n2')]);_,r,_=self.audit();self.assertEqual(r['rejected_rows'],1)
    def test_late_timestamp_rejected(self):
        self.batch('a',[self.record(minute='20'),self.record('n2')]);_,r,_=self.audit();self.assertEqual(r['rejected_rows'],1)
    def test_max_rows_fail_closed(self):
        self.cfg['raw_max_rows']=1;self.batch('a',[self.record(),self.record('n2')])
        with self.assertRaises(ValueError):self.audit()
    def test_max_bytes_fail_closed(self):
        self.cfg['raw_max_bytes']=5;self.batch('a',[self.record()])
        with self.assertRaises(ValueError):self.audit()
    def test_zip_read_only_and_flat_outputs(self):
        import zipfile
        d=self.batch('a',[self.record()]);z=self.p/'source.zip'
        with zipfile.ZipFile(z,'w') as archive:
            for f in d.iterdir():archive.write(f,'run/batches/a/'+f.name)
        before=pa.digest(z);_,r,_=self.rp.audit_batches(z,self.master,self.out,self.cfg)
        self.assertEqual(before,pa.digest(z));self.assertTrue(all(f.is_file() for f in self.out.iterdir()))
        self.assertEqual(r['valid_unique_observations'],1)
    def test_zip_traversal_refused(self):
        import zipfile
        z=self.p/'bad.zip'
        with zipfile.ZipFile(z,'w') as archive:archive.writestr('../responses.jsonl','{}')
        with self.assertRaises(ValueError):self.rp.RawSource(z)
    def test_zip_duplicate_names_refused(self):
        import zipfile,warnings
        z=self.p/'bad.zip'
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')
            with zipfile.ZipFile(z,'w') as a:a.writestr('responses.jsonl','{}');a.writestr('responses.jsonl','{}')
        with self.assertRaises(ValueError):self.rp.RawSource(z)
    def test_master_same_archive_selected(self):
        import zipfile
        z=self.p/'master.zip'
        with zipfile.ZipFile(z,'w') as a:a.writestr('run/master_core_N225_v2_logical.csv',self.master.to_csv(index=False))
        m,r=self.rp.load_source_master(z,self.master,self.out)
        self.assertEqual(len(m),2);self.assertNotIn('packaged master',r['origin'])
    def test_conflicting_masters_refused(self):
        import zipfile
        z=self.p/'master.zip';other=self.master.copy();other.loc[0,'openlr']='other'
        with zipfile.ZipFile(z,'w') as a:
            a.writestr('a/master_core_N225_v2_logical.csv',self.master.to_csv(index=False));a.writestr('b/master_core_N225_v2_logical.csv',other.to_csv(index=False))
        with self.assertRaises(ValueError):self.rp.load_source_master(z,self.master,self.out)
    def test_master_fallback_is_explicit(self):
        m,r=self.rp.load_source_master(self.raw,self.master,self.out)
        self.assertIn('packaged master',r['origin'])
    def test_changes_in_geometry_reported(self):
        self.batch('a',[self.record()]);x=self.record(minute='05')
        x['body']['flowSegmentData']['coordinates']['coordinate'][1]['longitude']=106.702
        self.batch('b',[x],minute='05');_,r,g=self.audit();self.assertEqual(g['n1']['distinct_geometry_count'],2)


class R4SpatialTests(unittest.TestCase):
    def setUp(self):
        import spatial_pipeline as sp,gzip
        self.sp=sp;self.tmp=tempfile.TemporaryDirectory();self.p=Path(self.tmp.name)
        v=pd.DataFrame({'vertex_id':[1,2],'osm_feature_id':['f1','f2'],'name':['A','B'],'road_name':['A','B'],
             'geometry_wkt':['LINESTRING (106.7 10.7, 106.701 10.7)','LINESTRING (106.701 10.7, 106.702 10.7)'],
             'geometry_edge_count':[1,1],'geometry_total_length_m':[110,110]})
        v.to_csv(self.p/'v.csv',index=False);pd.DataFrame([(1,2),(2,1)],columns=['src_id','dst_id']).to_csv(self.p/'e.csv',index=False)
        self.g=pa.Snapshot(self.p/'v.csv',self.p/'e.csv')
        self.reference={'type':'FeatureCollection','source_geojson_sha256':'source-test',
            'bound_vertices_sha256':pa.digest(self.p/'v.csv'),'features':[
            {'type':'Feature','properties':{'osm_feature_id':'f1','name':'A','vertex_id':1,'oneway':'no'},'geometry':{'type':'LineString','coordinates':[[106.7,10.7],[106.701,10.7]]}},
            {'type':'Feature','properties':{'osm_feature_id':'f2','name':'B','vertex_id':2,'oneway':'no'},'geometry':{'type':'LineString','coordinates':[[106.701,10.7],[106.702,10.7]]}}]}
        self.path=self.p/'roads.gz';self.save_reference()
    def save_reference(self):
        import gzip
        with gzip.open(self.path,'wt',encoding='utf-8') as f:json.dump(self.reference,f)
    def tearDown(self):self.tmp.cleanup()
    def test_bound_reference_and_full_geometry(self):
        r=self.sp.GeometryReference(self.g,self.path);self.assertEqual(len(r.geometries),2)
        self.assertIn('physical_geometry_length_m',r.enriched);self.assertEqual(list(r.enriched.vertex_id),[1,2])
    def test_binding_mismatch_rejected(self):
        self.reference['bound_vertices_sha256']='wrong';self.save_reference()
        with self.assertRaises(ValueError):self.sp.GeometryReference(self.g,self.path)
    def test_wrong_anchor_rejected(self):
        self.reference['features'][0]['geometry']['coordinates']=[[105,10],[105.01,10]];self.save_reference()
        with self.assertRaises(ValueError):self.sp.GeometryReference(self.g,self.path)
    def test_far_mapping_stays_review(self):
        r=self.sp.GeometryReference(self.g,self.path);ids,q,_=r.match([[105,10],[105.01,10]])
        self.assertEqual(ids,[]);self.assertEqual(q['mapping_status'],'REVIEW')
    def test_close_mapping_is_only_heuristic(self):
        r=self.sp.GeometryReference(self.g,self.path);ids,q,_=r.match([[106.7001,10.7],[106.7009,10.7]])
        self.assertEqual(ids,[1]);self.assertEqual(q['mapping_status'],'PASS_HEURISTIC')
        self.assertEqual(q['direction_status'],'UNVERIFIED_GEOMETRY_ORDER')
    def test_topology_audit_never_modifies_edges(self):
        r=self.sp.GeometryReference(self.g,self.path);before=self.g.edges.copy();audit=r.topology_audit(self.p)
        pd.testing.assert_frame_equal(before,self.g.edges);self.assertFalse(audit['legal_turns_ground_truth_verified'])
        self.assertEqual(audit['edges_without_shared_coordinate'],0)
    def test_missing_raw_no_relabel(self):
        r=self.sp.GeometryReference(self.g,self.path)
        m=pd.DataFrame([{'node_id':'n1','structural_vertex_id':1,'osm_feature_id':'f1','mapping_status':'PASS_HEURISTIC'}])
        q=pd.DataFrame([{'node_id':'n1','master_openlr':'old'}]);master=pd.DataFrame([{'node_id':'n1','openlr':'new'}])
        out,oq,report=self.sp.rebuild_identity_mappings(r,m,q,master,{},self.p)
        self.assertEqual(oq.master_openlr.iloc[0],'old');self.assertEqual(report['rebuilt_nodes'],0)
    def test_rebuild_input_not_modified(self):
        r=self.sp.GeometryReference(self.g,self.path)
        m=pd.DataFrame([{'node_id':'n1','structural_vertex_id':2,'osm_feature_id':'f2','mapping_status':'PASS_HEURISTIC'}])
        q=pd.DataFrame([{'node_id':'n1','master_openlr':'old'}]);master=pd.DataFrame([{'node_id':'n1','openlr':'new'}])
        g={'n1':{'openlr':'new','coordinates':[[106.7001,10.7],[106.7009,10.7]],'geometry_sha256':'test','timestamp':'2026-11-08T12:00:00Z','distinct_geometry_count':1}}
        out,oq,report=self.sp.rebuild_identity_mappings(r,m,q,master,g,self.p)
        self.assertEqual(q.master_openlr.iloc[0],'old');self.assertEqual(m.structural_vertex_id.iloc[0],2)
        self.assertEqual(out.structural_vertex_id.iloc[0],1);self.assertEqual(report['rebuilt_pass_heuristic'],1)
    def test_multiple_geometries_fail_closed(self):
        r=self.sp.GeometryReference(self.g,self.path)
        m=pd.DataFrame([{'node_id':'n1','structural_vertex_id':2,'osm_feature_id':'f2','mapping_status':'PASS_HEURISTIC'}])
        q=pd.DataFrame([{'node_id':'n1','master_openlr':'old'}]);master=pd.DataFrame([{'node_id':'n1','openlr':'new'}])
        g={'n1':{'openlr':'new','coordinates':[[106.7001,10.7],[106.7009,10.7]],'geometry_sha256':'test','timestamp':'2026-11-08T12:00:00Z','distinct_geometry_count':2}}
        out,oq,report=self.sp.rebuild_identity_mappings(r,m,q,master,g,self.p)
        self.assertEqual(oq.mapping_status.iloc[0],'REVIEW');self.assertEqual(report['rebuilt_pass_heuristic'],0)




class R4ReportingTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.p=Path(self.tmp.name)
        pd.DataFrame({'vertex_id':[1,2,3],'physical_geometry_length_m':[10,20,30]}).to_csv(self.p/'v.csv',index=False)
        pd.DataFrame([(1,2),(2,3),(3,2)],columns=['src_id','dst_id']).to_csv(self.p/'e.csv',index=False)
        self.g=pa.Snapshot(self.p/'v.csv',self.p/'e.csv')
    def tearDown(self):self.tmp.cleanup()
    def test_topk_reference_set_and_boundary(self):
        import data_quality as dq
        for source in [None,1]:
            key='pagerank' if source is None else 'ppr_1'
            pd.DataFrame({'vertex_id':self.g.ids,'score':self.g.reference(source=source)}).to_csv(self.p/(key+'_scores.csv'),index=False)
        pd.DataFrame([{'algorithm':'pagerank','source_id':'','error_bound_l1':1e-9},
                      {'algorithm':'ppr','source_id':'1','error_bound_l1':1e-9}]).to_csv(self.p/'rank_audit.csv',index=False)
        dq.topk_reference_check(self.g,self.p,[1],.15,1)
        r=pd.read_csv(self.p/'topk_reference_validation.csv')
        self.assertTrue(r.same_topk_set_as_high_precision_reference.all())
        self.assertTrue(r.sufficient_membership_gap_test.all())
    def test_baselines_are_diagnostics_not_modifications(self):
        import data_quality as dq
        r=pd.DataFrame({'vertex_id':self.g.ids,'score':self.g.reference()});r.to_csv(self.p/'pagerank_scores.csv',index=False)
        before=pa.digest(self.p/'pagerank_scores.csv');dq.degree_baseline_comparison(self.g,self.p,{1,2},1)
        self.assertEqual(before,pa.digest(self.p/'pagerank_scores.csv'))
        self.assertEqual(len(pd.read_csv(self.p/'degree_baseline_comparison.csv')),6)
    def test_missing_jit_telemetry_is_not_zero(self):
        import data_quality as dq
        pd.DataFrame({'case_id':['a']*3,'algorithm':['ppr']*3,'solver_time_sec':[1,2,3],
            'jvm_process_cpu_sec':[2,3,4],'gc_time_ms':[1,1,1]}).to_csv(self.p/'benchmark_runs.csv',index=False)
        dq.benchmark_runtime_diagnostics(self.p)
        self.assertTrue(pd.isna(pd.read_csv(self.p/'benchmark_runtime_diagnostics.csv').median_jit_compilation_ms.iloc[0]))
    def test_negative_jit_sentinel_is_ignored(self):
        import data_quality as dq
        pd.DataFrame({'case_id':['a']*3,'algorithm':['ppr']*3,'solver_time_sec':[1,2,3],
            'jvm_process_cpu_sec':[2,3,4],'gc_time_ms':[1,1,1],'jvm_compilation_time_ms':[-1,-1,-1]}).to_csv(self.p/'benchmark_runs.csv',index=False)
        dq.benchmark_runtime_diagnostics(self.p)
        self.assertTrue(pd.isna(pd.read_csv(self.p/'benchmark_runtime_diagnostics.csv').median_jit_compilation_ms.iloc[0]))

if __name__=='__main__':unittest.main(verbosity=2)
