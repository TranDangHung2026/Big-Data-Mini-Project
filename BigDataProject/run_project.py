#!/usr/bin/env python3
"""CO5135 R19. CLI: python -B run_project.py --check | --run | --self-test.
Normal execution does not invoke sbt or create source/build/result subfolders.
Spark and Scala compiler temporary files are isolated in the OS TEMP directory.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode=True
import argparse, csv, importlib.util, json, math, os, platform, re, shutil
import subprocess, tempfile, time, uuid, zipfile
from pathlib import Path
from collections import deque
from datetime import datetime, timezone
from runtime_text import configure_utf8
from r17_runtime_reliability import SPARK_COMMUNICATION, RUNTIME_POLICY
configure_utf8()
try:
    import numpy as np
    import pandas as pd
    import project_analysis as pa
    import data_quality as dq
    import raw_pipeline as rp
    import spatial_pipeline as sp
    import r5_audits as r5
    import r6_audits as r6
    import r7_support as r7
    import raw_audit_cache as rawcache
    import r8_quality as r8
    import runtime_guard as guard
    import r9_runtime as runtime9
    import r9_mapping as mapping9
    import r9_topology as topology9
    import r9_reports as reports9
    import r10_environment as environment10
    import r10_identity as epoch10
    import r10_models as models10
    import r15_models as models15
    import r16_config as controls16
    import r17_config as controls17
    import r18_protocol as controls18
    import r15_benchmark as benchmark15
except ModuleNotFoundError as exc:
    raise SystemExit(f"Thiếu thư viện {exc.name!r} trong Python {sys.executable}. "
                     "Chạy cell chuẩn bị môi trường hoặc: python -B setup_environment.py --install-missing") from exc

ROOT=Path(__file__).resolve().parent
IMPLEMENTATION='CO5135-GraphX-R19-FrozenFormalProtocol'
PATCH_VERSION='R19.0-FrozenFormalProtocol'


def load_config(root,overrides=None):
    with (Path(root)/'config.json').open(encoding='utf-8') as f:c=json.load(f)
    for key,value in {**runtime9.DEFAULTS,**environment10.DEFAULTS,**models15.DEFAULTS,**controls16.DEFAULTS,**controls17.DEFAULTS,**controls18.DEFAULTS}.items():c.setdefault(key,value)
    c.setdefault('r19_protocol_binding',{})
    c.setdefault('benchmark_entry_policy','advisory')
    c.setdefault('mapping_profiles_enabled', True)
    c.setdefault('rank_checkpoint_mode','resume')
    if c['rank_checkpoint_mode'] not in {'resume','restart'}: raise ValueError('Invalid rank_checkpoint_mode')
    c.setdefault('shared_data_dir','')
    c.setdefault('benchmark_include_whole_graph', True)
    c.setdefault('mapping_spatial_reaudit_enabled', True)
    c.setdefault('reuse_raw_audit_cache',True)
    c.setdefault('analysis_profile','explore')
    c.setdefault('raw_missing_reason_user_reported','Some collection gaps: API request quota exhaustion (user statement, not independently verified)')
    c.setdefault('raw_window_context',{})
    c.setdefault('benchmark_bootstrap_replicates',2000)
    c.setdefault('review_atlas_enabled',True)
    c.setdefault('topology_sensitivity_enabled',True)
    c.setdefault('review_atlas_edge_limit',150)
    required={'benchmark_forks','raw_observations','raw_timestamp_unit','raw_naive_timezone','raw_max_rows','mapping_review','raw_source','traffic_mode','geometry_reference','mapping_rebuild','raw_master_policy'}
    if not required.issubset(c):raise ValueError(f'Config incomplete: {sorted(required-set(c))}. Replace config.json with the supplied R19 file.')
    if overrides:
        unknown=set(overrides)-set(c)
        if unknown:raise ValueError(f'Unknown configuration keys: {unknown}')
        c.update(overrides)
    if type(c['mapping_profiles_enabled']) is not bool: raise ValueError('mapping_profiles_enabled must be boolean')
    if c['benchmark_entry_policy'] not in {'require_ready','advisory'}: raise ValueError('Invalid benchmark_entry_policy')
    if c['rank_checkpoint_mode'] not in {'resume','restart'}: raise ValueError('Invalid rank_checkpoint_mode')
    for key in ['benchmark_enabled','sensitivity_enabled','plots_enabled','verbose_logs','topology_review_enabled','review_atlas_enabled','topology_sensitivity_enabled','reuse_raw_audit_cache','benchmark_include_whole_graph','mapping_spatial_reaudit_enabled']:
        if not isinstance(c[key],bool):raise ValueError(f'{key} must be a JSON boolean')
    if not re.fullmatch(r'local\[(?:\*|[1-9]\d*)\]',c['master']):raise ValueError('This single-file-results launcher supports local[N]/local[*]; not cluster-mode publication')
    if not 0<c['reset_probability']<1 or not 0<c['target_l1_error']<1:raise ValueError('Invalid probability/tolerance')
    for key in ['top_k','partitions','max_iterations','max_vertices','benchmark_iterations','benchmark_repeats','benchmark_forks','minimum_observations','raw_max_rows']:
        if not isinstance(c[key],int) or isinstance(c[key],bool) or c[key]<1:raise ValueError(f'Invalid {key}')
    if not isinstance(c['benchmark_warmups'],int) or isinstance(c['benchmark_warmups'],bool) or c['benchmark_warmups']<0:raise ValueError('Invalid warmup count')
    if any(not isinstance(x,int) or isinstance(x,bool) or not 0<=x<2**63 for x in c['sample_seeds']):raise ValueError('Sample seeds must be nonnegative integers')
    if not re.fullmatch(r'[1-9][0-9]*[gGmM]',c['driver_memory']):raise ValueError('driver_memory must be e.g. 2g or 1024m')
    if any(not isinstance(x,(int,float)) or not math.isfinite(x) or not 0<x<1 for x in c['sensitivity_resets']):raise ValueError('Invalid sensitivity reset probability')
    if not c['source_ids'] or len(c['source_ids'])!=len(set(c['source_ids'])):raise ValueError('Sources must be nonempty and unique')
    for source in c['source_ids']:
        if not isinstance(source,int) or isinstance(source,bool):raise ValueError('Source IDs must be integers')
    for key in ['benchmark_partitions','sample_seeds','scales','checkpoints']:
        if not c[key] or len(c[key])!=len(set(c[key])):raise ValueError(f'Invalid/duplicate {key}')
    if any(isinstance(x,bool) or not isinstance(x,(int,float)) or not 0<x<=1 for x in c['scales']):raise ValueError('Scale outside (0,1]')
    if any(not isinstance(x,int) or x<1 for x in c['checkpoints']+c['benchmark_partitions']):raise ValueError('Invalid integer checkpoint/partition')
    if c['checkpoints']!=sorted(c['checkpoints']):raise ValueError('Checkpoints must be strictly increasing')
    if c['raw_timestamp_unit'] not in ['iso8601','s','ms','us','ns']:raise ValueError('Invalid raw timestamp unit')
    if c['checkpoints'][0]>c['max_iterations']:raise ValueError('Checkpoints exceed maximum iterations')
    if c.get('traffic_mode') not in {'raw','snapshot','canonical_csv'}:raise ValueError('traffic_mode must be raw, canonical_csv or explicit snapshot')
    if c.get('mapping_rebuild') not in {'identity_mismatch','all','off'}:raise ValueError('Invalid mapping_rebuild')
    if not isinstance(c.get('raw_min_confidence'),(int,float)) or isinstance(c.get('raw_min_confidence'),bool) or not 0<=c['raw_min_confidence']<=1:raise ValueError('Invalid raw_min_confidence')
    if c.get('raw_master_policy') not in {'source_if_unique','packaged'}:raise ValueError('Invalid raw_master_policy')
    if not isinstance(c.get('raw_demo_mode'),bool):raise ValueError('raw_demo_mode must be a boolean')
    if c.get('raw_speed_unit')!='KMPH':raise ValueError('Explicit KMPH raw input expected')
    for name in ['raw_max_line_bytes','raw_max_bytes','raw_max_batch_lag_seconds']:
        if isinstance(c.get(name),bool) or not isinstance(c.get(name),int) or c[name]<1:raise ValueError('Invalid '+name)
    for key in ('raw_expected_interval_seconds', 'benchmark_jvm_warmup_rounds'):
        if type(c.get(key)) is not int or c[key] < (1 if key == 'raw_expected_interval_seconds' else 0):
            raise ValueError('Invalid '+key)
    for key in ('topk_tie_atol','topk_tie_rtol'):
        if isinstance(c.get(key),bool) or not isinstance(c.get(key),(int,float)) or not math.isfinite(c[key]) or c[key]<0:
            raise ValueError('Invalid '+key)
    if type(c['traffic_min_hour_coverage']) not in (int,float) or not 0 <= c['traffic_min_hour_coverage'] <= 1:
        raise ValueError('Invalid traffic_min_hour_coverage')
    if not isinstance(c['r19_protocol_binding'],dict):raise ValueError('Invalid formal binding')
    if c['analysis_profile'] not in {'explore','formal'}:raise ValueError('Invalid analysis_profile')
    if not isinstance(c['raw_window_context'],dict):raise ValueError('Invalid raw_window_context')
    for key,minimum in [('benchmark_bootstrap_replicates',100),('review_atlas_edge_limit',1)]:
        if type(c[key]) is not int or c[key]<minimum:raise ValueError('Invalid '+key)
    runtime9.validate_config(c)
    environment10.validate_config(c)
    models15.validate_config(c)
    controls16.validate_config(c)
    controls17.validate_config(c)
    controls18.validate_config(c)
    from local_paths import rebase_inputs
    c = rebase_inputs(root,c)
    if c['traffic_mode']=='raw' and not c['raw_source'] and c.get('shared_data_dir'):
        c['raw_source']=c['shared_data_dir']
    return c



def validate_checkpoint_equivalence(frame):
    """Require every declared native smoke case exactly once, not 36 duplicate rows."""
    required={'algorithm','source_id','reset_probability','checkpoint','l1_difference','passed'}
    if not required.issubset(frame) or len(frame)!=36:
        raise RuntimeError('Incomplete native checkpoint equivalence table')
    expected={(alg,src,reset,it) for alg,src in [('pagerank',None),('ppr',101),('ppr',997),('ppr',1009)]
              for reset in (0.1,0.15,0.2) for it in (3,7,13)}
    keys=[]
    for row in frame.itertuples():
        source=None if pd.isna(row.source_id) else float(row.source_id)
        keys.append((row.algorithm,source,float(row.reset_probability),float(row.checkpoint)))
    if len(set(keys))!=36 or set(keys)!=expected:
        raise RuntimeError('Wrong or duplicate native checkpoint equivalence cases')
    diff=pd.to_numeric(frame.l1_difference,errors='raise')
    if (not frame.passed.astype(str).str.lower().eq('true').all()
        or not np.isfinite(diff).all() or diff.lt(0).any() or diff.gt(1e-10).any()):
        raise RuntimeError('Resumed native GraphX disagrees with restart baseline')
    return True


def path_at(root,value):
    p=Path(value).expanduser();return (p if p.is_absolute() else Path(root)/p).resolve()


def batch_command(args,comspec):
    # Constructed local arguments only. Reject cmd variable expansion and embedded quotes.
    if any(any(ch in str(a) for ch in ('"','%','!','\r','\n','\x00')) for a in args):
        raise ValueError('Windows batch paths/arguments must not contain quotes, %, ! or newlines')
    return f'"{comspec}" /d /s /v:off /c "'+ ' '.join('"'+str(a)+'"' for a in args)+'"'


class Project:
    def __init__(self,root=ROOT,overrides=None):
        self.root=Path(root).resolve();self.cfg=load_config(self.root,overrides)
        if self.cfg.get('shared_data_dir'):
            from local_paths import resolve_data_dir
            resolve_data_dir(self.root,self.cfg['shared_data_dir'])
        self.results=self.root/'results'
        if guard.is_link(self.results): raise ValueError('results/ must not be a symlink to input data or another folder')
        if self.results.is_dir():
            unsafe=[p.name for p in self.results.iterdir() if guard.is_link(p) or not p.is_file()]
            if unsafe: raise ValueError('results/ must be flat, without symlinks: '+', '.join(unsafe))
        tempbase=Path(tempfile.gettempdir()).resolve()
        if tempbase==self.root or self.root in tempbase.parents:raise RuntimeError('TEMP/TMP must be outside the project')
        if not self.results.is_dir():raise FileNotFoundError('Extract the supplied results/ folder first. No additional project folder is auto-created.')
        self.env=os.environ.copy();self.env['PYTHONDONTWRITEBYTECODE']='1'
        self.env['PYTHONUTF8']='1'; self.env['PYTHONIOENCODING']='utf-8'
        self.env['PROJ_NETWORK']='OFF'
        self.env.setdefault('SPARK_LOCAL_IP','127.0.0.1')
        # This workflow is local-only. Spark binds locally, not to a public interface.
        home=self.cfg['java_home']
        if home:
            h=path_at(self.root,home);j=h/'bin'/('java.exe' if os.name=='nt' else 'java')
            if not j.is_file():raise FileNotFoundError(f'Invalid JAVA_HOME: {h}')
            self.env['JAVA_HOME']=str(h);self.env['PATH']=str(h/'bin')+os.pathsep+self.env.get('PATH','')
        tree=guard.scan_project(self.root)
        if tree['errors']: raise RuntimeError('Cannot inventory project: '+str(tree['errors']))
        self.dirs_before=set(tree['directories']); self.links_before=set(tree['links'])
        self.raw_guard_start=None
        self.files_before={p.name:(p.stat().st_mtime_ns,p.stat().st_size) for p in self.results.iterdir() if p.is_file()}
        self.stage_timings=[]
        from r17_suite import check_suite_lock
        check_suite_lock(self.root)
        self.input_signatures={}
        for key in ('vertices','edges','core_scope','mapping','mapping_qa','traffic_master','geometry_reference','mapping_review','traffic_statistics','traffic_statistics_csv_reference','raw_observations','mapping_corrections','topology_corrections','identity_epoch_review','r17_segment_turn_review','r17_traffic_direction_review'):
            value=self.cfg.get(key)
            if not value: continue
            f=path_at(self.root,value)
            if self.results==f or self.results in f.parents:
                raise ValueError('Input files must not be inside results/: '+key)
            if f.is_file():
                sig=guard.signature(f)
                self.input_signatures[str(f)]=(sig['bytes'],sig['mtime_ns'],sig['sha256'])
        self.status={'implementation':IMPLEMENTATION,'patch_version':PATCH_VERSION,'run_id':str(uuid.uuid4()),'started_utc':datetime.now(timezone.utc).isoformat(),
            'state':'RUNNING','config':self.cfg,'ready_for_official_claims':False,'stages':{},'warnings':[],'outputs':{},
            'code_sha256':{p.name:pa.digest(p) for p in self.root.iterdir() if p.is_file() and p.suffix in {'.py','.scala','.ipynb'}},
            'basis':'User PDF objectives; explicit supplied graph/traffic snapshot. No silent raw sync or invented topology.'}
        from r19_release import execution_identity
        self.status['r19_execution_identity']=execution_identity(self.root)
        self.status['r19_formal_protocol']=dict(self.cfg.get('r19_protocol_binding',{}))

    def save(self):pa.write_json(self.results,'run_manifest.json',self.status)

    def timed(self,name,operation):
        started=datetime.now(timezone.utc).isoformat();t=time.perf_counter();outcome='FAILED';returned=False
        try:
            result=operation();returned=True
            from r11_reporting import stage_outcome
            outcome=stage_outcome(name,result,self.status)
            return result
        finally:
            self.stage_timings.append({'stage':name,'started_utc':started,
                'elapsed_seconds':time.perf_counter()-t,'outcome':outcome,
                'function_completed':returned,
                'timing_scope':'whole_pipeline_stage; separate_from_GraphX_solver_timer'})
            pa.write_csv(self.results,'stage_timings.csv',pd.DataFrame(self.stage_timings))

    def prepare_window(self):
        if self.cfg['traffic_mode']!='raw':return
        source=path_at(self.root,self.cfg['raw_source'])
        window=r7.bind_window(self.cfg,source)
        self.status['window_selection']=window
        self.raw_guard_start=guard.read_raw_state(source)
        if self.raw_guard_start['fingerprint']!=window['source_metadata_fingerprint']:
            raise RuntimeError('Raw changed while freezing the run; finish all downloads/updates before retrying.')
        pa.write_json(self.results,'raw_snapshot_guard_start.json',self.raw_guard_start)
        pa.write_json(self.results,'raw_window_selection.json',window)
        print('RAW window:',window['start_inclusive_utc'],'->',window['end_exclusive_utc'],window['selection_policy'],flush=True)
        self.save()

    def temporary(self,label):
        from temp_workspace import Workspace
        def recorded(report):
            if not hasattr(self,'status'): self.status={}
            self.status.setdefault('temporary_workspaces',[]).append(report)
            if report['status'] != 'CLEANED':
                self.status.setdefault('warnings',[]).append('TEMP_CLEANUP_'+report['status']+': '+report['path'])
        return Workspace(self.root,label,recorded)

    def tool(self,name):
        explicit=self.cfg.get('spark_submit','') if name=='spark-submit' else ''
        if explicit:
            p=path_at(self.root,explicit)
            if not p.is_file():raise FileNotFoundError(p)
            if os.name=='nt' and p.suffix.lower() not in {'.exe','.com','.cmd','.bat'}:raise ValueError('Select Windows .cmd/.bat/.exe launcher, not Unix script')
            return str(p)
        candidates=[name+ext for ext in ('.cmd','.bat','.exe','.com')] if os.name=='nt' else [name]
        home=self.env.get('JAVA_HOME' if name=='java' else 'SPARK_HOME','').strip('"')
        if home:
            for n in candidates:
                p=Path(home)/'bin'/n
                if p.is_file():return str(p.resolve())
        for n in candidates:
            p=shutil.which(n,path=self.env.get('PATH'))
            if p:return str(Path(p).resolve())
        raise FileNotFoundError(f'{name} not found. Set spark_submit/java_home in config.json or PATH.')

    def command(self,args,log,cwd=None):
        args=list(map(str,args));command=args
        if os.name=='nt' and Path(args[0]).suffix.lower() in {'.cmd','.bat'}:
            comspec=self.env.get('COMSPEC',str(Path(self.env.get('SystemRoot',r'C:\Windows'))/'System32/cmd.exe'))
            command=batch_command(args,comspec)
        log_path=pa.outpath(self.results,log);tail=deque(maxlen=35);lines=[]
        if '--mode' in args and args[args.index('--mode')+1]=='benchmark':
            return runtime9.run_observed(command,args=args,cwd=cwd or self.root,env=self.env,
                log_path=log_path,cfg=self.cfg,echo=self.cfg['verbose_logs'])
        print('>',subprocess.list2cmdline(args),flush=True)
        kwargs={} if os.name=='nt' else {'start_new_session':True}
        with log_path.open('w',encoding='utf-8') as f:
            with subprocess.Popen(command,cwd=str(cwd or self.root),env=self.env,shell=False,
                stdin=subprocess.DEVNULL,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
                text=True,encoding='utf-8',errors='replace',bufsize=1,**kwargs) as proc:
                try:
                    for line in proc.stdout:
                        f.write(line);f.flush();tail.append(line);lines.append(line)
                        if self.cfg['verbose_logs'] or any(tag in line for tag in ['CHECK ','BENCH ','error:','Exception']):print(line,end='',flush=True)
                    code=proc.wait()
                except BaseException:
                    if os.name=='nt':subprocess.run(['taskkill','/PID',str(proc.pid),'/T','/F'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,check=False)
                    else:
                        import signal
                        try:os.killpg(proc.pid,signal.SIGTERM)
                        except ProcessLookupError:pass
                    if proc.poll() is None:proc.kill()
                    proc.wait();raise
        if code:raise RuntimeError(f'Command exited {code}; inspect {log_path}\n'+''.join(tail))
        return ''.join(lines)

    def graph_check(self):
        c=self.cfg
        self.graph=pa.Snapshot(path_at(self.root,c['vertices']),path_at(self.root,c['edges']),c['max_vertices'])
        self.geometry_reference=None
        if c.get('geometry_reference'):
            self.geometry_reference=sp.GeometryReference(self.graph,path_at(self.root,c['geometry_reference']))
            self.status['full_geometry']=self.geometry_reference.publish(self.results)
            self.status['topology_source_audit']=self.geometry_reference.topology_audit(self.results)
            self.graph.vertices=self.geometry_reference.enriched.copy()
        corrected,edge_report=topology9.apply_edge_corrections(self.graph,self.geometry_reference,self.results,
            path_at(self.root,c['topology_corrections']) if c['topology_corrections'] else '')
        self.status['topology_corrections']=edge_report
        if edge_report.get('added_edges',0) or edge_report.get('removed_edges',0):
            pa.write_csv(self.results,'edges_effective.csv',corrected)
            self.graph=pa.Snapshot(self.graph.vfile,self.results/'edges_effective.csv',c['max_vertices'])
            self.geometry_reference.snapshot=self.graph
            self.geometry_reference.edge_set=set(zip(corrected.src_id,corrected.dst_id))
            self.graph.vertices=self.geometry_reference.enriched.copy()
            shutil.copy2(self.results/'topology_edge_audit.csv',self.results/'topology_edge_audit_before_corrections.csv')
            self.status['topology_source_audit']=self.geometry_reference.topology_audit(self.results)
        if c['segment_proposal_enabled']:
            self.status['segment_proposal']=topology9.segment_proposal(self.geometry_reference,self.results,
                max_edges=c['segment_proposal_max_edges'])
        info=self.graph.diagnostics(c['source_ids'],path_at(self.root,c['core_scope']))
        self.core=dq.core_ids(self.graph,path_at(self.root,c['core_scope']))
        info['input_mode']='explicit local snapshot; not silently synchronized with Drive'
        info['goal_pdf']='Project_Introduction.pdf: PR/PPR structural scores, performance, exploratory traffic relation'
        info['scope_distinction']='TomTom observation locations and OSM-feature graph vertices are different populations; counts are reported independently'
        info['review_queue_vertices']=dq.review_queue(self.graph,self.core,self.results,top_k=c['top_k'])
        dq.source_table(self.graph,c['source_ids'],self.core,self.results)
        if all(path_at(self.root,c[x]).is_file() for x in ['mapping','mapping_qa','traffic_master']):
            identity=dq.node_identity_audit(pa.read_csv(path_at(self.root,c['mapping'])),
                pa.read_csv(path_at(self.root,c['mapping_qa'])),pa.read_csv(path_at(self.root,c['traffic_master'])),self.results)
            self.status['mapping_identity']=identity
            if identity['identity_mismatch_nodes']:
                self.status['warnings'].append(f"{identity['identity_mismatch_nodes']} TomTom nodes had identity mismatches BEFORE rebuild; see mapping_repair_queue_before.csv")
        self.status['graph']=info
        notes=pa.geometry_audit(self.graph);pa.write_csv(self.results,'geometry_audit.csv',notes)
        for source,data in info['sources'].items():
            if data['reachable_including_source']-1<c['top_k']:raise ValueError(f'Source {source} cannot return requested non-source Top-k')
        if not notes.empty:self.status['warnings'].append(f'{len(notes)} geometry/attribute discrepancies need review; see geometry_audit.csv. Full geometry restoration does not certify atomic segments.')
        self.status['warnings'].append('OSM-feature connectivity/turn restrictions are inherited from input, not automatically certified.')
        pa.write_json(self.results,'graph_audit.json',info)
        self.prepare_traffic_inputs()
        self.status['mapping_review_worklist']=r6.mapping_worklist(self.graph,self.effective_mapping,
            self.effective_qa,self.traffic_master,self.results)
        self.status['graph_model']=models10.publish_contract(self.graph,self.geometry_reference,self.effective_mapping,
            self.effective_qa,self.traffic_master,c['source_ids'],self.core,self.results)
        if c['segment_proposal_enabled']:
            self.status['segment_source_candidates']=models10.source_candidates(self.results,c['source_ids'])
        if c['traffic_mode']=='raw':
            self.status['identity_epoch_candidates']=epoch10.epoch_mapping_candidates(self.geometry_reference,self.graph,self.results)
        self.status['stages']['input_validation']='PASS';self.save()
        return info

    def build(self):
        self.spark=self.tool('spark-submit');self.java=self.tool('java')
        version=self.command([self.spark,'--version'],'spark_version.log')
        java_version=self.command([self.java,'-version'],'java_version.log')
        homes=[]
        if self.env.get('SPARK_HOME'):homes.append(Path(self.env['SPARK_HOME'].strip('"')))
        homes.append(Path(self.spark).parent.parent)
        spec=importlib.util.find_spec('pyspark')
        if spec and spec.origin:homes.append(Path(spec.origin).parent)
        home=next((h.resolve() for h in homes if (h/'jars').is_dir()),None)
        if home is None:raise FileNotFoundError('Cannot find the runtime Spark jars. Set SPARK_HOME explicitly.')
        jars=home/'jars'
        core=list(jars.glob('spark-core_2.12-*.jar'));compiler=list(jars.glob('scala-compiler-2.12.*.jar'))
        if len(core)!=1 or len(compiler)!=1:raise ValueError('Use Spark 3.5.x / Scala 2.12, with its Scala compiler JAR. Spark 4.x is not supported by this package.')
        sv=core[0].name[len('spark-core_2.12-'):-4];scv=compiler[0].name[len('scala-compiler-'):-4]
        if not sv.startswith('3.5.'):raise ValueError('Expected Spark 3.5.x')
        clean='\n'.join(line for line in version.splitlines() if not re.search(r'\b(scala|java|jdk)\b',line,re.I))
        if not re.search(r'\bversion\s+'+re.escape(sv)+r'(?![\w.])',clean,re.I):raise ValueError('spark-submit version differs from SPARK_HOME JARs')
        for name in [f'spark-graphx_2.12-{sv}.jar',f'spark-sql_2.12-{sv}.jar',f'scala-library-{scv}.jar',f'scala-reflect-{scv}.jar']:
            if not (jars/name).is_file():raise FileNotFoundError(f'Missing matching runtime library: {name}')
        jmatch=re.search(r'(?:version\s+)?"(\d+)(?:\.\d+)',java_version)
        if jmatch and jmatch.group(1)!='17':self.status['warnings'].append('JDK 17 is the intended environment; detected different Java major version')
        src=self.root/'GraphXJob.scala';self.jar=self.results/'graphx_r13.jar'
        fingerprint={'spark':sv,'scala':scv,'source_sha256':pa.digest(src),'java':java_version.strip(),
                     'classpath_policy':'compile directly against selected runtime jars; no sbt version drift'}
        cache=self.results/'build_manifest.json'
        if cache.is_file() and self.jar.is_file():
            old=json.loads(cache.read_text(encoding='utf-8'))
            if old.get('fingerprint')==fingerprint and old.get('jar_sha256')==pa.digest(self.jar):
                self.status['build']=fingerprint;self.status['stages']['build']='PASS_REUSED';self.save();print('Reusing matching GraphX JAR');return
        candidate=self.jar.with_name(self.jar.name+'.tmp')
        try:
            with self.temporary('build') as work:
                classes=Path(work)/'classes';classes.mkdir()
                self.command([self.java,'-Dfile.encoding=UTF-8','-Dscala.usejavacp=true','-cp',str(jars/'*'),
                    'scala.tools.nsc.Main','-encoding','UTF-8','-deprecation','-feature','-unchecked','-d',str(classes),str(src)],'build.log',cwd=work)
                if not (classes/'GraphXJobR5.class').is_file():raise RuntimeError('Expected compiled entry point is absent')
                with zipfile.ZipFile(candidate,'w',zipfile.ZIP_DEFLATED) as z:
                    for p in sorted(classes.rglob('*.class')):z.write(p,p.relative_to(classes).as_posix())
                    z.writestr('META-INF/r5-build.json',json.dumps(fingerprint,indent=2))
            candidate.replace(self.jar)
        finally:candidate.unlink(missing_ok=True)
        pa.write_json(self.results,'build_manifest.json',{'fingerprint':fingerprint,'jar_sha256':pa.digest(self.jar)})
        self.status['build']=fingerprint;self.status['stages']['build']='PASS';self.save()

    def spark_job(self,mode,options,log,output=None):
        with self.temporary('spark') as work:
            args=[self.spark,'--master',self.cfg['master'],'--driver-memory',self.cfg['driver_memory'],
                '--conf','spark.driver.bindAddress=127.0.0.1','--conf','spark.driver.host=127.0.0.1',
                '--conf','spark.sql.warehouse.dir='+(Path(work)/'warehouse').as_uri(),
                '--conf','spark.local.dir='+str(Path(work)/'spark_local'),
                '--conf','spark.eventLog.enabled=false',
                '--conf','spark.driver.extraJavaOptions=-Dfile.encoding=UTF-8',
                '--conf','spark.executor.extraJavaOptions=-Dfile.encoding=UTF-8',
                '--conf','spark.sql.legacy.parquet.nanosAsLong=true',
                *[part for key,value in controls16.SPARK_OBSERVABILITY.items() for part in ('--conf',key+'='+value)],
                *[part for key,value in SPARK_COMMUNICATION.items() for part in ('--conf',key+'='+value)],
                '--class','GraphXJobR5',self.jar,'--mode',mode,'--results',output or self.results]
            for k,v in options.items():args.extend(['--'+k,str(v)])
            return self.command(args,log,cwd=work)

    def rank_options(self,graph=None,sources=None,reset=None,target=None):
        c=self.cfg;g=graph or self.graph
        return {'vertices':g.vfile,'edges':g.efile,'sources':','.join(map(str,sources or c['source_ids'])),
            'partitions':c['partitions'],'reset':c['reset_probability'] if reset is None else reset,
            'target':c['target_l1_error'] if target is None else target,'top-k':c['top_k'],
            'max-iterations':c['max_iterations'],'checkpoints':','.join(map(str,c['checkpoints'])),
            'checkpoint-mode':c['rank_checkpoint_mode'],'collect-limit':c['max_vertices'],'tie-atol':c['topk_tie_atol'],'tie-rtol':c['topk_tie_rtol']}

    def spark_selftest(self):
        with self.temporary('selftest') as t:
            t=Path(t);v=t/'vertices.csv';e=t/'edges.csv'
            pd.DataFrame({'vertex_id':[101,205,307,409,997,1009]}).to_csv(v,index=False)
            pd.DataFrame([(101,205),(101,307),(205,307),(307,409),(307,997),(409,409)],columns=['src_id','dst_id']).to_csv(e,index=False)
            tiny=pa.Snapshot(v,e)
            opt=self.rank_options(tiny,[101,205],target=1e-10);opt.update({'top-k':3,'max-iterations':320,'checkpoints':'20,40,80,160,320'})
            if self.cfg['rank_checkpoint_mode']=='resume':
                self.spark_job('checkpoint-selftest',opt,'spark_checkpoint_selftest.log',t)
                equivalence=pa.read_csv(t/'checkpoint_equivalence.csv')
                validate_checkpoint_equivalence(equivalence)
                pa.write_csv(self.results,'checkpoint_equivalence.csv',equivalence)
                self.status['stages']['real_checkpoint_equivalence']='PASS'
            self.spark_job('rank',opt,'spark_selftest.log',t)
            report=pa.validate_rank_results(tiny,t,self.cfg['reset_probability'],1e-10,[101,205],top_k=3)
            pa.write_csv(self.results,'spark_selftest_validation.csv',pd.DataFrame(report))
            r5.checkpoint_stability(t,3,self.cfg['topk_tie_atol'],self.cfg['topk_tie_rtol'])
        self.status['stages']['real_spark_selftest']='PASS';self.save()

    def rank(self):
        self.spark_job('rank',self.rank_options(),'rank.log')
        report=pa.validate_rank_results(self.graph,self.results,self.cfg['reset_probability'],self.cfg['target_l1_error'],self.cfg['source_ids'],top_k=self.cfg['top_k'])
        self.status['stages']['rank_and_independent_audit']='PASS';self.status['numerical_validation']=report;self.save()
        dq.export_core_rankings(self.graph,self.results,self.core,self.cfg['source_ids'],self.cfg['top_k'])
        dq.structural_bias_checks(self.graph,pa.read_csv(self.results/'pagerank_scores.csv'),self.core,self.results)
        dq.degree_baseline_comparison(self.graph,self.results,self.core,self.cfg['top_k'])
        dq.topk_reference_check(self.graph,self.results,self.cfg['source_ids'],self.cfg['reset_probability'],self.cfg['top_k'])
        dq.review_queue(self.graph,self.core,self.results,pa.read_csv(self.results/'pagerank_scores.csv'),self.cfg['top_k'])
        self.status['topk_certification']=r8.certify_rankings(self.graph,self.results,self.cfg['reset_probability'],self.cfg['source_ids'],self.cfg['top_k'],self.core)
        self.status['topk_ties']=r5.tie_diagnostics(self.results,self.cfg['source_ids'],self.cfg['top_k'],self.cfg['topk_tie_atol'],self.cfg['topk_tie_rtol'])
        self.status['topk_reporting']=reports9.export_tie_inclusive(self.graph,self.results,self.cfg['source_ids'],
            self.cfg['reset_probability'],self.cfg['top_k'],self.core,self.cfg['topk_tie_atol'],self.cfg['topk_tie_rtol'])
        self.status['ranking_stability']=r5.checkpoint_stability(self.results,self.cfg['top_k'],self.cfg['topk_tie_atol'],self.cfg['topk_tie_rtol'])
        if self.cfg['topology_review_enabled']:
            self.status['topology_review']=r5.topology_review(self.results,self.cfg['source_ids'],self.cfg['top_k'])
            from review_priority import from_audit
            self.status['single_edge_review_priority']=(from_audit(self.graph,self.cfg['source_ids'],self.results)
                if self.geometry_reference is not None else
                {'status':'NOT_AVAILABLE_NO_CURRENT_GEOMETRY_REFERENCE','graph_edits_applied':0})
        if self.cfg['review_atlas_enabled']:
            self.status['review_atlas']=r6.review_atlas(self.geometry_reference,self.raw_geometries,
                self.effective_mapping,self.traffic_master,self.effective_qa,self.results,
                edge_limit=self.cfg['review_atlas_edge_limit'])
        self.save()

    def topology_sensitivity(self):
        """Diagnostic GraphX scenario, never an automatic correction of road connectivity."""
        if self.geometry_reference is None:
            self.status['stages']['topology_sensitivity']='NOT_APPLICABLE_NO_REFERENCE';return
        audit=pa.read_csv(self.results/'topology_edge_audit.csv',keep_default_na=False)
        retained,flagged=r6.flagged_edge_scenario(self.graph,audit)
        base_hash=pa.digest(self.graph.efile)
        info={'scenario':'remove_all_flagged_edges','baseline_edges_sha256':base_hash,
              'baseline_edges':len(self.graph.edges),'scenario_edges':len(retained),
              'hypothetically_removed_edges':len(flagged),'input_edges_modified':False,
              'caveat':'Flags do not establish incorrect edges. This is model sensitivity, not a repaired/validated road graph.'}
        pa.write_csv(self.results,'topology_scenario_flagged_edges.csv',flagged)
        info['connectivity_impact']=r7.topology_impact(self.graph,retained,flagged,self.cfg['source_ids'],self.results)
        if not len(flagged):
            info['status']='NO_FLAGGED_EDGES'
        elif retained.empty:
            info['status']='NOT_RUN_EMPTY_SCENARIO_GRAPH'
        else:
            with self.temporary('topology_scenario') as work:
                work=Path(work);efile=work/'scenario_edges.csv';retained.to_csv(efile,index=False)
                trial=pa.Snapshot(self.graph.vfile,efile,self.cfg['max_vertices'])
                reach={str(src):len(trial.bfs(src)) for src in self.cfg['source_ids']}
                info['reachable_including_source']=reach
                if min(reach.values())<=self.cfg['top_k']:
                    info['status']='NOT_RUN_INSUFFICIENT_REACHABLE_TOPK'
                else:
                    self.spark_job('rank',self.rank_options(graph=trial),'topology_sensitivity.log',work)
                    validated=pa.validate_rank_results(trial,work,self.cfg['reset_probability'],
                        self.cfg['target_l1_error'],self.cfg['source_ids'],top_k=self.cfg['top_k'])
                    metrics=r6.compare_topology_scenario(self.results,work,self.cfg['source_ids'],
                        self.cfg['top_k'],self.cfg['topk_tie_atol'],self.cfg['topk_tie_rtol'])
                    pa.write_csv(self.results,'topology_sensitivity_metrics.csv',metrics)
                    pa.write_csv(self.results,'topology_sensitivity_validation.csv',pd.DataFrame(validated))
                    # Retain only direct numerical evidence, all files remain flat in results/.
                    for key in ['pagerank',*[f'ppr_{x}' for x in self.cfg['source_ids']]]:
                        for suffix in ['_scores.csv','_topk.csv']:
                            shutil.copy2(work/(key+suffix),self.results/('topology_scenario_'+key+suffix))
                    info['status']='COMPLETED_HYPOTHETICAL_SCENARIO'
                    info['metrics']=metrics.to_dict('records')
        if pa.digest(self.graph.efile)!=base_hash:raise RuntimeError('Baseline edges changed during scenario')
        pa.write_json(self.results,'topology_sensitivity_report.json',info)
        self.status['topology_sensitivity']=info
        self.status['stages']['topology_sensitivity']=info['status'];self.save()

    def sensitivity(self):
        rows=[];audits=[];top_tables=[];validations=[]
        for reset in self.cfg['sensitivity_resets']:
            if reset==self.cfg['reset_probability']:continue
            with self.temporary('sensitivity') as t:
                t=Path(t);self.spark_job('rank',self.rank_options(reset=reset),f'sensitivity_reset_{reset}.log',t)
                report=pa.validate_rank_results(self.graph,t,reset,self.cfg['target_l1_error'],self.cfg['source_ids'],top_k=self.cfg['top_k'])
                validations.extend([{**x,'reset_probability':reset} for x in report])
                audit=pa.read_csv(t/'rank_audit.csv');audits.append(audit)
                for key in ['pagerank']+[f'ppr_{x}' for x in self.cfg['source_ids']]:
                    r=pa.read_csv(t/(key+'_scores.csv')).set_index('vertex_id').score
                    ref=pa.read_csv(self.results/(key+'_scores.csv')).set_index('vertex_id').score
                    metrics=r7.parameter_change(r,ref,self.cfg['top_k'],
                        source=int(key[4:]) if key.startswith('ppr_') else None)
                    rows.append({'algorithm_source':key,'reset_probability':reset,
                        'reference_reset':self.cfg['reset_probability'],**metrics})
                    table=pa.read_csv(t/(key+'_topk.csv'));table['algorithm_source']=key;table['reset_probability']=reset
                    top_tables.append(table)
        pa.write_csv(self.results,'parameter_sensitivity.csv',pd.DataFrame(rows))
        if audits:pa.write_csv(self.results,'sensitivity_rank_audit.csv',pd.concat(audits,ignore_index=True))
        if top_tables:pa.write_csv(self.results,'sensitivity_topk.csv',pd.concat(top_tables,ignore_index=True))
        if validations:pa.write_csv(self.results,'sensitivity_independent_validation.csv',pd.DataFrame(validations))
        self.status['stages']['parameter_sensitivity']='PASS' if rows else 'NOT_REQUESTED'
        self.save()

    def blocked_benchmark(self,admission):
        gate={'version':'R10-separated-qualification','status':'BLOCKED_ENVIRONMENT','performance_claim_ready':False,
              'measurements_retained':0,'rows_removed':0,'measurement_plan_complete':False,
              'process_completed':False,'runtime_complete':False,'telemetry_complete':False,
              'environment_qualified':False,'timing_precision_qualified':False,
              'timing_warning_configurations':None,'reason':admission.get('issues',[]),
              'interpretation':'Performance stage not launched; numerical and traffic stages may continue independently.'}
        pa.write_json(self.results,'benchmark_measurement_gate.json',gate)
        self.status['benchmark_measurement_gate']=gate
        self.status['benchmark']={'configurations':0,'timing_warnings':None,'measurements_retained':0,'cv_available':False}
        self.status['stages']['benchmark']='BLOCKED_ENVIRONMENT';self.save()
        return gate

    def benchmark_stage(self):
        """One fresh decision at the stage boundary; no automatic retries."""
        admission=environment10.preflight(self.results,self.cfg,'before_benchmark')
        self.status['benchmark_launch_preflight']=admission
        if not admission['admitted']:
            return self.blocked_benchmark(admission)
        self.timed('spark_benchmark_selftest',self.spark_benchmark_selftest)
        # Each JVM is checked again after smoke/preparation, not from a cached decision.
        return self.benchmark()

    def benchmark(self):
        c=self.cfg
        r7.host_snapshot(self.results,'before')
        audit=pa.read_csv(self.results/'rank_audit.csv')
        iterations=max(c['benchmark_iterations'],int(audit.iterations.max()))
        names=['benchmark_runs.csv','benchmark_topk.csv','repeatability.csv','benchmark_preparation.csv',
               'benchmark_warmups.csv','benchmark_environment.csv','benchmark_jvm_warmup.csv','benchmark_solver_events.csv','benchmark_case_sweep_warmups.csv']
        collected={n:[] for n in names};schedules=[];completed_forks=[];reference_rows=[];reference_cache={}
        with self.temporary('samples') as t:
            measured_source=getattr(self,'benchmark_source_id',c['source_ids'][0])
            cases,details=pa.prepare_samples(self.graph,t,measured_source,c['scales'],c['sample_seeds'],c['benchmark_partitions'],c['top_k'],include_whole_graph=c['benchmark_include_whole_graph'])
            pa.write_csv(self.results,'sample_manifest.csv',details)
            self.status['benchmark_protocol']={'design':'R15_fixed_full_case_preparation_no_selective_retries',
                'unique_cases':len(cases),'planned_forks':c['benchmark_forks'],'rounds_per_fork':c['benchmark_repeats'],
                'case_sweep_warmup_rounds':c['benchmark_case_sweep_warmups'],'warmups_per_algorithm_per_visit':c['benchmark_warmups'],'jvm_warmup_rounds':c['benchmark_jvm_warmup_rounds'],'iterations_fixed':iterations,
                'duplicate_sample_requests_not_repeated':int(details.duplicate_sample.sum()),
                'base_scope':'source-reachable BFS scaling, plus explicitly requested whole graph; identical cases deduplicated',
                'explicit_whole_graph_requested':c['benchmark_include_whole_graph'],
                'full_graph_present':bool(details.covers_whole_graph.any())}
            self.status['benchmark_protocol']['planned_measurements']=len(cases)*2*c['benchmark_forks']*c['benchmark_repeats']
            self.status['benchmark_protocol']['adaptive_retry_enabled']=False
            self.status['benchmark_protocol']['planned_warmup_solver_invocations']=(
                len(cases)*2*c['benchmark_forks']*c['benchmark_repeats']*c['benchmark_warmups']
                +2*c['benchmark_forks']*c['benchmark_jvm_warmup_rounds']
                +len(cases)*2*c['benchmark_forks']*c['benchmark_case_sweep_warmups'])
            self.status['benchmark_protocol']['numerical_acceptance_unchanged']=True
            self.status['benchmark_protocol']['warmup_case_policy']='fixed_extreme_scale_then_complete_case_sweep'
            self.status['benchmark_protocol']['watchdog']={k:c[k] for k in runtime9.DEFAULTS if k.startswith('benchmark_')}
            self.status['benchmark_protocol']['sampling_overhead']='Host telemetry sampled during execution; same protocol for all measured cases'
            self.status['benchmark_protocol']['scope']='local machine only; partitions are not machines'
            self.status['benchmark_protocol']['runtime_policy_version']=PATCH_VERSION
            self.status['benchmark_protocol']['r17_2_runtime_policy']=RUNTIME_POLICY
            self.status['benchmark_protocol']['timings_poolable_with_R17_1']=False
            self.status['benchmark_protocol']['timings_poolable_with_R17_0']=False
            self.status['benchmark_protocol']['spark_observability_policy']=dict(controls16.SPARK_OBSERVABILITY)
            self.status['benchmark_protocol']['process_diagnostics_policy']={k:c[k] for k in controls16.DEFAULTS if k.startswith('r16_process_')}
            self.status['benchmark_protocol']['timings_poolable_with_R15']=False
            self.status['benchmark_protocol']['sampling_overhead']='Mandatory host telemetry retained. Optional whole-process probe mode is predeclared; diagnostic scan time is never subtracted from solver time'
            self.status['benchmark_protocol']['resource_policy']={k:c[k] for k in environment10.DEFAULTS if k.startswith('benchmark_')}
            self.status['benchmark_protocol']['reference_audit']='Independent per-sample Top-k values; not a full-vector independent benchmark residual'
            self.status['benchmark_protocol']['model_id']=self.status.get('graph_model',{}).get('model_id')
            self.status['benchmark_protocol']['benchmark_ppr_source_id']=measured_source
            self.status['benchmark_protocol']['calibrated_source_ids']=list(c['source_ids'])
            self.status['benchmark_protocol']['source_scope']='Timings use the explicitly bound benchmark source; other sources are calibration evidence only; suites retain separate attempts'
            self.status['benchmark_protocol']['r17_diagnostic_policy']={k:c[k] for k in controls17.DEFAULTS if k.startswith('r17_process_')}
            self.status['benchmark_protocol']['benchmark_ppr_source_key']=c.get('r17_benchmark_source_key','')
            pa.write_json(self.results,'benchmark_predeclared_design.json',self.status['benchmark_protocol'])
            self.save()
            for fork in range(1,c['benchmark_forks']+1):
                admission=environment10.preflight(self.results,c,f'fork_{fork:02d}')
                if not admission['admitted']:
                    self.status['benchmark_stop_reason']={'before_fork':fork,'issues':admission['issues']}
                    if not completed_forks:return self.blocked_benchmark(admission)
                    break
                schedule=r7.make_schedule(cases,c['benchmark_repeats'],fork,c['order_seed'])
                dq.validate_schedule(schedule,cases,c['benchmark_repeats'],fork)
                schedule_file=Path(t)/'schedule.csv';schedule.to_csv(schedule_file,index=False)
                schedules.append(schedule)
                pa.write_csv(self.results,'benchmark_schedule.csv',pd.concat(schedules,ignore_index=True))
                with self.temporary('benchmark_output') as out:
                    try:
                        self.spark_job('benchmark',{'cases':Path(t)/'benchmark_cases.csv','schedule':schedule_file,
                            'reset':c['reset_probability'],'target':c['target_l1_error'],'iterations':iterations,
                            'repeats':c['benchmark_repeats'],'warmups':c['benchmark_warmups'],'top-k':c['top_k'],
                            'fork-id':fork,'jvm-warmup-rounds':c['benchmark_jvm_warmup_rounds'],
                            'case-sweep-warmup-rounds':c['benchmark_case_sweep_warmups']},f'benchmark_fork_{fork:02d}.log',out)
                        run=pa.read_csv(Path(out)/'benchmark_runs.csv',keep_default_na=False)
                        sweep=benchmark15.validate_sweep(pa.read_csv(Path(out)/'benchmark_case_sweep_warmups.csv'),cases,c['benchmark_case_sweep_warmups'],fork,iterations)
                        self.status.setdefault('r15_warmup_validation',[]).append(sweep)
                        keys=['fork_id','case_id','repeat','algorithm','case_order','algorithm_order','sequence']
                        expected=schedule[keys].sort_values(keys).reset_index(drop=True)
                        actual=run[keys].sort_values(keys).reset_index(drop=True)
                        pd.testing.assert_frame_equal(actual,expected,check_dtype=False)
                    except BaseException as exc:
                        pa.write_json(self.results,'benchmark_failure.json',dict(fork_id=fork, error=f'{type(exc).__name__}: {exc}', partial_data_is_not_a_successful_benchmark=True))
                        raise
                    finally:
                        r8.retain_benchmark_evidence(self.results,out,names,fork,collected)
                reference_rows.append(models10.validate_benchmark_topk(cases,run,pa.read_csv(Path(self.results)/f'benchmark_fork_{fork:02d}_benchmark_topk.csv'),
                    c['reset_probability'],c['target_l1_error'],c['top_k'],reference_cache))
                pa.write_csv(self.results,'benchmark_reference_validation.csv',pd.concat(reference_rows,ignore_index=True))
                completed_forks.append(fork)
                self.status['benchmark_forks_completed']=len(completed_forks);self.save()
                environment_gate=environment10.audit_fork(self.results,fork,c,expected_run_count=len(cases)*2*c['benchmark_repeats'])
                if not environment_gate['environment_qualified'] and c['benchmark_stop_after_environment_violation']:
                    self.status['benchmark_stop_reason']={'after_fork':fork,'issues':environment_gate['issues']}
                    break
        info=pa.benchmark_summary(self.results,c['timing_cv_warning_pct'])
        from r14_diagnostics import measurement_diagnostics
        self.status['r14_measurement_diagnostics']=measurement_diagnostics(self.results,pa.read_csv(self.results/'benchmark_runs.csv'))
        self.status['r15_benchmark_diagnostics']=benchmark15.round_diagnostics(self.results,pa.read_csv(self.results/'benchmark_runs.csv'))
        dq.benchmark_runtime_diagnostics(self.results)
        self.status['benchmark_diagnostics']=r5.benchmark_diagnostics(self.results,c['timing_cv_warning_pct'])
        self.status['benchmark']=info
        self.status['benchmark_measurement_gate']=environment10.measurement_quality(self.results,c,c['benchmark_forks'],completed_forks,self.status['benchmark_protocol']['planned_measurements'])
        self.status['benchmark_health']=r7.benchmark_health(self.results)
        r7.host_snapshot(self.results,'after')
        if c['plots_enabled']:
            try:
                r7.benchmark_plots(self.results)
                reports9.benchmark_log_plots(self.results)
            except ImportError: self.status['warnings'].append('R7 benchmark plots unavailable; numerical tables retained.')
        self.status['benchmark_fork_uncertainty']=r6.benchmark_fork_analysis(
            self.results,c['order_seed'],c['benchmark_bootstrap_replicates'])
        hard=['uncertified_configurations','incomplete_topk_configurations','cache_mismatches']
        if any(info[k] for k in hard):raise RuntimeError('Benchmark validity gate failed; see benchmark_summary.csv')
        self.status['stages']['benchmark']=self.status['benchmark_measurement_gate']['status']
        self.save()

    def spark_benchmark_selftest(self):
        # Exercise the NEW Scala schedule/telemetry path before committing a long benchmark.
        with self.temporary('benchmark_selftest') as t:
            t=Path(t)
            pd.DataFrame({'vertex_id':[101,205,307,409,997]}).to_csv(t/'v.csv',index=False)
            pd.DataFrame([(101,205),(101,307),(205,307),(307,409),(307,997),(409,409)],columns=['src_id','dst_id']).to_csv(t/'e.csv',index=False)
            tiny=pa.Snapshot(t/'v.csv',t/'e.csv')
            cases,details=pa.prepare_samples(tiny,t,101,[1.0],[42],[2],3)
            schedule=r7.make_schedule(cases,2,1,2026);schedule.to_csv(t/'schedule.csv',index=False)
            self.spark_job('benchmark',{'cases':t/'benchmark_cases.csv','schedule':t/'schedule.csv',
                'reset':.15,'target':1e-8,'iterations':32,'repeats':2,'warmups':0,'top-k':3,'fork-id':1,'case-sweep-warmup-rounds':1},
                'spark_benchmark_selftest.log',t)
            runs=pa.read_csv(t/'benchmark_runs.csv')
            if len(runs)!=4 or not runs.certified.astype(str).str.lower().eq('true').all() or not runs.k_returned.eq(3).all():
                raise RuntimeError('Real GraphX benchmark self-test failed')
            required_times={'solver_started_epoch_ms','solver_finished_epoch_ms','solver_wall_sec'}
            if not required_times.issubset(runs):raise RuntimeError('R9 JAR telemetry schema missing; rebuild source/JAR together')
            for col in required_times:
                if not np.isfinite(pd.to_numeric(runs[col],errors='raise')).all():
                    raise RuntimeError('Real Spark benchmark produced non-finite timing metadata')
            events=pa.read_csv(t/'benchmark_solver_events.csv')
            if not {'event','phase'}.issubset(events):
                raise RuntimeError('R15 solver event journal incomplete: missing phase/event columns')
            measured_events=events[events.phase.eq('measurement')]
            if len(measured_events)!=8 or measured_events.event.eq('START').sum()!=4 or measured_events.event.eq('END').sum()!=4:
                raise RuntimeError('R9 solver event journal incomplete in real Spark self-test')
            benchmark15.validate_sweep(pa.read_csv(t/'benchmark_case_sweep_warmups.csv'),cases,1,1,32)
            pa.write_csv(self.results,'spark_case_sweep_selftest.csv',pa.read_csv(t/'benchmark_case_sweep_warmups.csv'))
            pa.write_csv(self.results,'spark_benchmark_selftest_events.csv',events)
            pa.write_csv(self.results,'spark_benchmark_selftest_validation.csv',runs)
        self.status['stages']['real_benchmark_selftest']='PASS';self.save()

    def prepare_traffic_inputs(self):
        """Fail on an explicit missing raw source BEFORE starting an expensive Spark run."""
        c=self.cfg
        self.traffic_master=pa.read_csv(path_at(self.root,c['traffic_master']))
        self.effective_mapping=pa.read_csv(path_at(self.root,c['mapping']))
        self.effective_qa=pa.read_csv(path_at(self.root,c['mapping_qa']))
        self.raw_statistics=None;self.raw_geometries={}
        if c['traffic_mode']=='raw':
            if not c['raw_source']:
                raise ValueError('Set DATA_DIR in the notebook or --data-dir to the existing external data folder, or supply --raw-source as a local folder/ZIP. No automatic fallback to old aggregates.')
            source=path_at(self.root,c['raw_source'])
            self.traffic_master,selection=rp.load_source_master(source,self.traffic_master,self.results,c['raw_master_policy'])
            self.status['raw_master_selection']=selection
            self.raw_statistics,report,self.raw_geometries,cache_info=rawcache.audit_with_cache(source,self.traffic_master,self.results,c)
            self.status['raw_audit_cache']=cache_info
            if cache_info['cache_hit']:
                print('RAW audit: reused after full input SHA-256 verification.',flush=True)
                self.files_before.pop('raw_audit_cache.zip',None)
            demo=source==path_at(self.root,'data/raw_sample_20261108.zip') or bool(c.get('raw_demo_mode'))
            report['bundled_three_batch_demo']=demo
            if demo:
                report['collection_scope']='THREE REAL BATCHES FOR DEMONSTRATION ONLY; not the full collection period'
                self.status['warnings'].append('Using only the bundled three-batch raw DEMO, not the complete user collection.')
            pa.write_json(self.results,'raw_observations_audit.json',report)
        elif c['traffic_mode']=='canonical_csv':
            raw=path_at(self.root,c['raw_observations']) if c['raw_observations'] else None
            if raw is None:raise ValueError('canonical_csv mode needs raw_observations')
            self.raw_statistics,report=dq.audit_raw(raw,self.traffic_master,self.results,c['raw_timestamp_unit'],c['raw_naive_timezone'],c['raw_max_rows'])
        else:
            _,report=dq.audit_raw(None,self.traffic_master,self.results)
            report['status']='EXPLICIT_SNAPSHOT_NO_RAW_AUDIT'
            pa.write_json(self.results,'raw_observations_audit.json',report)
        if c['traffic_mode']=='raw':
            report=r7.annotate_local_audit(report,self.traffic_master,self.results,c)
        self.status['raw_observations']=report
        self.status['raw_coverage']=report.get('temporal_coverage',{'status':'NOT_REQUESTED'})
        # Preserve the before/after distinction; neither original input is overwritten.
        for name in ['mapping_identity_nodes.csv','mapping_repair_queue.csv']:
            if (self.results/name).is_file():shutil.copy2(self.results/name,self.results/(name.replace('.csv','_before.csv')))
        if self.geometry_reference is not None and self.raw_geometries:
            self.effective_mapping,self.effective_qa,rebuild=sp.rebuild_identity_mappings(
                self.geometry_reference,self.effective_mapping,self.effective_qa,self.traffic_master,
                self.raw_geometries,self.results,c['mapping_rebuild'])
            self.status['mapping_rebuild']=rebuild
        else:
            pa.write_csv(self.results,'mapping_effective.csv',self.effective_mapping)
            pa.write_csv(self.results,'mapping_qa_effective.csv',self.effective_qa)
            self.status['mapping_rebuild']={'rebuilt_nodes':0,'reason':'No matching raw geometry or source-bound geometry reference'}
        if c['mapping_spatial_reaudit_enabled']:
            self.effective_mapping,self.effective_qa,spatial_report=r8.reaudit_mapping(
                self.geometry_reference,self.effective_mapping,self.effective_qa,self.traffic_master,self.raw_geometries,self.results)
            self.status['mapping_spatial_reaudit']=spatial_report
        self.effective_mapping,self.effective_qa,self.status['mapping_corrections']=mapping9.apply_corrections(
            self.geometry_reference,self.effective_mapping,self.effective_qa,self.traffic_master,self.raw_geometries,self.results,
            path_at(self.root,c['mapping_corrections']) if c['mapping_corrections'] else '')
        if self.status['mapping_corrections'].get('mapping_nodes_replaced',0):
            if (self.results/'mapping_spatial_reaudit.csv').is_file():
                shutil.copy2(self.results/'mapping_spatial_reaudit.csv',self.results/'mapping_spatial_reaudit_before_corrections.csv')
            self.effective_mapping,self.effective_qa,self.status['mapping_spatial_reaudit']=r8.reaudit_mapping(
                self.geometry_reference,self.effective_mapping,self.effective_qa,self.traffic_master,self.raw_geometries,self.results)
        self.status['mapping_identity_after']=dq.node_identity_audit(
            self.effective_mapping,self.effective_qa,self.traffic_master,self.results)
        remaining=int(self.status['mapping_identity_after']['identity_mismatch_nodes'])
        self.status['warnings']=[w for w in self.status['warnings'] if 'identity mismatches BEFORE rebuild' not in w]
        if remaining:self.status['warnings'].append(f'{remaining} TomTom nodes STILL have identity mismatches after mapping processing.')
        review_count=int(self.effective_qa.mapping_status.astype(str).eq('REVIEW').sum()) if 'mapping_status' in self.effective_qa else 0
        self.status['mapping_review_remaining']={'review_nodes':review_count,'identity_mismatch_nodes':remaining,
            'manual_ground_truth_claim':False}
        if review_count:self.status['warnings'].append(f'{review_count} mapping nodes remain REVIEW; identity consistency is not geometry validation.')
        self.status['stages']['raw_input_preflight']=report['status']
        self.save()

    def traffic(self):
        c=self.cfg
        paths={k:path_at(self.root,c[k]) for k in ['traffic_statistics','mapping','mapping_qa','traffic_master']}
        self.status['traffic_inputs']={k:{'path':str(p),'sha256':pa.digest(p) if p.is_file() else None} for k,p in paths.items()}
        self.status['traffic_inputs']['effective_mapping_sha256']=pa.digest(self.results/'mapping_effective.csv')
        self.status['traffic_inputs']['effective_qa_sha256']=pa.digest(self.results/'mapping_qa_effective.csv')
        if self.raw_statistics is not None:
            statistics=self.raw_statistics
            # Comparison is optional; different time windows are never labelled data errors.
            ref=path_at(self.root,c.get('traffic_statistics_csv_reference','')) if c.get('traffic_statistics_csv_reference') else None
            if ref is not None and ref.is_file():dq.compare_aggregates(pa.read_csv(ref),statistics,self.results)
        else:
            p=paths['traffic_statistics']
            if not p.is_file():raise FileNotFoundError(p)
            if p.suffix.lower() in {'.parquet','.pq'}:
                try:statistics=pd.read_parquet(p)
                except ImportError:
                    self.spark_job('parquet',{'input':p},'traffic_export.log')
                    statistics=pa.read_csv(self.results/'traffic_statistics_export.csv')
            else:statistics=pa.read_csv(p)
        review=path_at(self.root,c['mapping_review']) if c['mapping_review'] else None
        if review is not None and not review.is_file():raise FileNotFoundError(review)
        context={'vertices_sha256':pa.digest(self.graph.vfile),'edges_sha256':pa.digest(self.graph.efile),
                 'mapping_sha256':pa.digest(self.results/'mapping_effective.csv'),'qa_sha256':pa.digest(self.results/'mapping_qa_effective.csv')}
        ranking=pa.read_csv(self.results/'pagerank_scores.csv')
        report=pa.traffic_analysis(self.graph,ranking,statistics,self.effective_mapping,self.effective_qa,
            self.traffic_master,self.results,c['minimum_observations'],review_path=review,review_context=context,
            raw_audit=self.status['raw_observations'],top_k=c['top_k'])
        if report['status']=='EXPLORATORY_ONLY':
            nodes=pa.read_csv(self.results/'traffic_nodes.csv')
            report['dependency_audit']=dq.traffic_robustness(self.graph,ranking,pa.read_csv(self.results/'mapping_audit.csv'),
                nodes,self.core,self.results,c['top_k'],c['order_seed'])
            if self.raw_statistics is not None and c['traffic_mode']=='raw':
                rp.temporal_correlations(self.results,nodes)
                report['temporal_weighting_sensitivity']=r5.traffic_time_sensitivity(self.results,c['traffic_min_hour_coverage'])
            report['spatial_aggregation_sensitivity']=r8.traffic_sensitivity(self.graph,ranking,self.results,use_spatial_weights=c['mapping_spatial_reaudit_enabled'] and self.status.get('mapping_spatial_reaudit',{}).get('status')=='COMPLETED_CONSERVATIVE_REAUDIT')
            report['r9_scope_sensitivity']=reports9.traffic_scope_sensitivity(self.graph,ranking,self.results,self.core,
                self.status['raw_observations'].get('identity_drift',{}),seed=c['order_seed'],k=c['top_k'],
                raw_backed=c['traffic_mode']=='raw')
            report['raw_window']=self.status['raw_observations']
            pa.write_json(self.results,'traffic_report.json',report)
        if c['identity_epoch_review'] and c['traffic_mode']!='raw':
            raise ValueError('Reviewed epochs require current raw audit; old raw epoch outputs cannot be reused in snapshot mode')
        report['reviewed_epoch_analysis']=epoch10.reviewed_epoch_traffic(self.geometry_reference,self.graph,ranking,self.results,
            path_at(self.root,c['identity_epoch_review']) if c['identity_epoch_review'] else '')
        pa.write_json(self.results,'traffic_report.json',report)
        if c['mapping_profiles_enabled']:
            from r14_mapping import analyze_profiles
            # pa.traffic_analysis has already validated the entire hash-bound review.
            # Read decisions without rewriting mapping_review_applied.csv.
            rejected=set()
            if review is not None:
                decisions=pa.read_csv(review,dtype=str,keep_default_na=False)
                rejected=set(decisions.loc[decisions.decision.str.upper().eq('REJECTED'),'node_id'])
            audit=pa.read_csv(self.results/'mapping_audit.csv')
            baseline=set(audit.loc[dq.true_values(audit.eligible_after_manual_review),'node_id'])
            self.status['mapping_profiles']=analyze_profiles(self.geometry_reference,self.effective_mapping,
                self.effective_qa,self.traffic_master,self.raw_geometries,statistics,ranking,self.results,
                baseline_nodes=baseline,minimum_observations=c['minimum_observations'],
                rejected_nodes=rejected,core=self.core)
            if c.get('r15_mapping_enabled',False):
                from r15_mapping import analyze as analyze_r15
                if self.status['mapping_profiles'].get('status')=='EXPLORATORY_SENSITIVITY_ONLY':
                    self.status['r15_mapping']=analyze_r15(self.geometry_reference,self.effective_mapping,self.traffic_master,
                        self.raw_geometries,statistics,ranking,self.results,pa.read_csv(self.results/'r14_mapping_profiles.csv',keep_default_na=False),
                        baseline_nodes=baseline,minimum_observations=c['minimum_observations'])
                else:self.status['r15_mapping']={'status':'NO_CURRENT_BOUND_GEOMETRY'}
        else:
            self.status['mapping_profiles']={'status':'NOT_REQUESTED'}
        self.status['traffic']=report;self.status['stages']['traffic_analysis']=report['status']
        if c.get('r16_mapping_review_enabled',False):
            from r16_mapping import run_review
            self.status['r16_mapping_review']=run_review(self)
        else:self.status['r16_mapping_review']={'status':'NOT_REQUESTED'}
        self.save()

    def completion_report(self):
        from r11_reporting import completion_report
        result=completion_report(self)
        if self.cfg.get('r17_extensions_enabled',False):
            from r17_reporting import write_objective_report
            self.status['r17_objectives']=write_objective_report(self)
        return result

    def finish(self):
        # Inspect first, retain all reasons, and never turn a failed run into PASS.
        report=guard.inspect(self)
        prior=self.status['state']
        self.status['state_before_guard']=prior
        self.status['input_output_guard']=report
        self.status['all_new_project_directories']=report['all_new_project_directories']
        self.status['recognized_editor_auxiliary_directories']=report['recognized_editor_auxiliary_directories']
        self.status['unexpected_new_project_directories']=report['unexpected_new_project_directories']
        self.status['reference_inputs_changed_during_run']=[r['path'] for r in report['reference_differences']]
        self.status['reference_metadata_only_changes']=report['reference_metadata_only_changes']
        self.status['code_changed_during_run']=report['code_changed_during_run']
        raw=report['raw_snapshot']
        if raw['checked']:self.status['raw_snapshot_metadata_unchanged_at_finish']=raw['unchanged']
        self.status['mutable_outer_log']='project_run.log excluded from outputs until notebook wrapper closes and seals it'
        if guard.is_link(self.results) or not self.results.is_dir():
            # Writing a manifest through a replaced results link could damage data.
            print(guard.render(report),flush=True)
            raise RuntimeError('results/ was replaced or linked; refusing ALL final writes')
        pa.write_json(self.results,'temporary_cleanup.json',{'workspaces':self.status.get('temporary_workspaces',[]),'scope':'closed workspaces observed before this manifest; outer benchmark workspace is finalized separately','swept_system_temp':False})
        for warning in report['warnings']:
            self.status['warnings'].append(warning['code']+': '+', '.join(warning.get('paths',[])))
        pa.write_json(self.results,'input_output_guard.json',report)
        # Outputs must belong to this run, be regular files and remain readable.
        for p in self.results.iterdir():
            if p.name in {'run_manifest.json','.project_run.lock','.keep','project_run.log'}:continue
            if guard.is_link(p) or not p.is_file():continue  # Already a blocking issue in report.
            try:
                fingerprint=(p.stat().st_mtime_ns,p.stat().st_size)
                reused=(self.status['stages'].get('build') in {'PASS','PASS_REUSED'}
                        and p.name in {'graphx_r13.jar','build_manifest.json'})
                if self.files_before.get(p.name)!=fingerprint or reused:
                    sig=guard.signature(p)
                    self.status['outputs'][p.name]={'bytes':sig['bytes'],'sha256':sig['sha256']}
            except (OSError,ValueError,RuntimeError) as exc:
                report['issues'].append({'code':'OUTPUT_UNREADABLE_OR_UNSTABLE','paths':[p.name],
                                         'detail':f'{type(exc).__name__}: {exc}'})
                self.status['outputs'].pop(p.name,None)
        report['passed']=not report['issues']
        if not report['passed']:
            self.status['state']='FAILED_INPUT_OR_OUTPUT_GUARD'
            self.status['ready_for_official_claims']=False
            self.status['guard_error']='; '.join(item['code'] for item in report['issues'])
        pa.write_json(self.results,'input_output_guard.json',report)
        gp=self.results/'input_output_guard.json';sig=guard.signature(gp)
        self.status['outputs'][gp.name]={'bytes':sig['bytes'],'sha256':sig['sha256']}
        self.status['finished_utc']=datetime.now(timezone.utc).isoformat();self.save()
        if not report['passed'] or report['warnings']:print(guard.render(report),flush=True)

    def execute(self,check_only=False,smoke_only=False):
        lock=self.results/'.project_run.lock'
        try:fd=os.open(lock,os.O_CREAT|os.O_EXCL|os.O_WRONLY)
        except FileExistsError:raise RuntimeError('Another run may be active. Remove results/.project_run.lock only after confirming no run is active.')
        os.write(fd,str(os.getpid()).encode());os.close(fd)
        try:
            self.save()
            if smoke_only:
                self.timed('build',self.build);self.timed('spark_rank_selftest',self.spark_selftest);self.timed('spark_benchmark_selftest',self.spark_benchmark_selftest)
                self.status['state']='REAL_SPARK_SMOKE_TEST_PASSED';return self.status
            if not check_only and self.cfg['benchmark_enabled'] and self.cfg.get('benchmark_model')=='segment':
                raise ValueError('Segment timing requires a sealed analysis: run --run --no-benchmark first, then --benchmark-only --benchmark-model segment')
            if not check_only and self.cfg['benchmark_enabled']:
                self.initial_benchmark_preflight=self.timed('benchmark_initial_preflight',
                    lambda:environment10.preflight(self.results,self.cfg,'initial'))
                self.status['initial_benchmark_preflight']=self.initial_benchmark_preflight
                self.status['initial_preflight_role']=self.cfg['benchmark_entry_policy']+'; fresh decision still required immediately before benchmark'
                if self.cfg['benchmark_entry_policy']=='require_ready' and not self.initial_benchmark_preflight['admitted']:
                    self.blocked_benchmark(self.initial_benchmark_preflight)
                    self.status.update(state='RUN_BLOCKED_BEFORE_RAW',raw_scanned=False,
                        next_action='Resolve recorded resource conditions, or explicitly choose --no-benchmark for numerical/data work.')
                    self.completion_report()
                    return self.status
                print('R19: admission will be checked again immediately before benchmark.',flush=True)
            self.timed('window_selection',self.prepare_window)
            self.timed('input_validation_and_raw',self.graph_check)
            if check_only:
                self.status['state']='INPUT_CHECKED_ONLY';return self.status
            self.timed('build',self.build);self.timed('spark_rank_selftest',self.spark_selftest)
            self.timed('ranking_and_independent_audit',self.rank)
            if self.cfg['topology_sensitivity_enabled']:self.timed('topology_sensitivity',self.topology_sensitivity)
            else:self.status['stages']['topology_sensitivity']='NOT_REQUESTED'
            if self.cfg['benchmark_enabled']:self.timed('benchmark',self.benchmark_stage)
            else:self.status['stages']['benchmark']='NOT_REQUESTED'
            if self.cfg['sensitivity_enabled']:self.timed('parameter_sensitivity',self.sensitivity)
            else:self.status['stages']['parameter_sensitivity']='NOT_REQUESTED'
            self.timed('traffic_analysis',self.traffic)
            self.status['segment_experiment']=self.timed('segment_experiment',lambda:models10.run_segment_experiment(self))
            self.status['r15_segment_comparison']=self.timed('r15_segment_comparison',lambda:models15.run_comparison(self))
            from r16_models import run_segment_analysis
            self.status['r16_segment_analysis']=self.timed('r16_segment_analysis',lambda:run_segment_analysis(self))
            if self.cfg.get('r17_extensions_enabled',False):
                from r17_traffic import run_traffic_extensions
                self.status['r17_segment_traffic']=self.timed('r17_segment_traffic',lambda:run_traffic_extensions(self))
            if self.cfg['plots_enabled']:
                try:
                    with self.temporary('plot_config') as mpltemp:
                        old_mpl=os.environ.get('MPLCONFIGDIR');os.environ['MPLCONFIGDIR']=mpltemp
                        try:
                            pa.plots(self.results,include_benchmark=bool(self.status.get('benchmark',{}).get('configurations',0)),
                                include_traffic=self.status.get('traffic',{}).get('status')=='EXPLORATORY_ONLY')
                            if self.cfg.get('r17_extensions_enabled',False):
                                from r17_reporting import segment_plots
                                self.status['r17_segment_figures']=segment_plots(self)
                        finally:
                            if old_mpl is None:os.environ.pop('MPLCONFIGDIR',None)
                            else:os.environ['MPLCONFIGDIR']=old_mpl
                except ImportError:self.status['warnings'].append('Matplotlib missing; plots skipped, numerical results retained.')
            # Do not conflate software success with validated geography/mapping/provenance.
            self.status['state']='COMPLETED_WITH_DATA_QUALIFICATIONS'
            self.completion_report()
            self.status['warnings'].append('Review traffic_report.json and geometry_audit.csv before official scientific claims.')
            self.status['ready_for_official_claims']=False
            return self.status
        except BaseException as exc:
            self.status['state']='FAILED';self.status['error']=f'{type(exc).__name__}: {exc}';raise
        finally:
            try:
                self.finish()
                if self.status['state']=='FAILED_INPUT_OR_OUTPUT_GUARD' and sys.exc_info()[0] is None:
                    raise RuntimeError('Input/output invariance guard failed: '+self.status.get('guard_error','UNKNOWN')+
                        '. See results/input_output_guard.json; run python -B run_project.py --diagnose-last-run (no Spark).')
            finally:
                if not guard.is_link(self.results):lock.unlink(missing_ok=True)


def run(root=ROOT,overrides=None,check_only=False,smoke_only=False):
    return Project(root,overrides).execute(check_only,smoke_only)


def profile_overrides(name):
    if name=='explore':return {}
    if name=='formal':return {'analysis_profile':'formal','benchmark_forks':5,'benchmark_repeats':3,'benchmark_warmups':1,'sample_seeds':[42,2026],'benchmark_partitions':[2]}
    raise ValueError('profile must be explore or formal')


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    g=p.add_mutually_exclusive_group(required=True)
    g.add_argument('--check',action='store_true');g.add_argument('--run',action='store_true');g.add_argument('--self-test',action='store_true');g.add_argument('--smoke-test',action='store_true');g.add_argument('--verify-results',action='store_true');g.add_argument('--diagnose-last-run',action='store_true');g.add_argument('--benchmark-preflight',action='store_true');g.add_argument('--benchmark-only',action='store_true');g.add_argument('--verify-benchmark-only',action='store_true');g.add_argument('--diagnose-power',action='store_true');g.add_argument('--verify-package',action='store_true');g.add_argument('--overview',action='store_true')
    p.add_argument('--project',default=str(ROOT));p.add_argument('--no-benchmark',action='store_true')
    p.add_argument('--profile',choices=['explore','formal'],default='explore')
    p.add_argument('--data-dir',default=None,help='Shared input folder outside the project')
    p.add_argument('--benchmark-model',choices=['feature','segment'],default=None,help='Explicit graph for benchmark-only; segment requires a verified segment analysis bundle')
    p.add_argument('--raw-source',default=None,help='Existing LOCAL raw folder or ZIP; read-only, no sync')
    p.add_argument('--start',default=None,help='ISO timestamp with timezone, inclusive')
    p.add_argument('--end',default=None,help='Predeclared ISO timestamp with timezone, exclusive; required for formal')
    args=p.parse_args()
    if args.self_test:
        import unittest
        suite=unittest.defaultTestLoader.loadTestsFromNames(['test_project','test_raw_contract','test_r5','test_r6','test_r7','test_r8','test_integration_r8','test_runtime_guard','test_r9','test_r10','test_r10_integration','test_r11','test_r12','test_r13','test_r14','test_r14_1','test_r14_2','test_r15','test_r16','test_r16_1','test_r17','test_r17_1','test_r17_2','test_r17_suite_status','test_r18','test_r18_0_1','test_r19'])
        result=unittest.TextTestRunner(verbosity=2).run(suite)
        if not result.wasSuccessful():sys.exit(1)
    elif args.overview:
        from r16_overview import write_overview
        print(json.dumps(write_overview(Path(args.project)/'results'),ensure_ascii=False,indent=2))
    elif args.verify_package:
        from verify_package import verify
        result=verify(Path(args.project))
        print(json.dumps(result,ensure_ascii=False,indent=2));sys.exit(0 if result['verified'] else 1)
    elif args.diagnose_power:
        from power_status import diagnose
        print(json.dumps(diagnose(Path(args.project)/'results'),ensure_ascii=False,indent=2))
    elif args.benchmark_preflight:
        if (Path(args.project)/'results/.project_run.lock').exists():
            raise RuntimeError('A project run may be active; standalone preflight must not write during that run.')
        result=environment10.preflight(Path(args.project)/'results',load_config(args.project),'manual')
        print(json.dumps(result,ensure_ascii=False,indent=2));sys.exit(0 if result['admitted'] else 2)
    elif args.verify_benchmark_only:
        from r11_benchmark import verify_latest
        result=verify_latest(Path(args.project)/'results')
        print(json.dumps(result,ensure_ascii=False,indent=2));sys.exit(0 if result['verified'] else 1)
    elif args.diagnose_last_run:
        guard.print_last_run(args.project)
    elif args.verify_results:
        result=r8.verify_results(Path(args.project)/'results')
        print(json.dumps(result,ensure_ascii=False,indent=2))
        sys.exit(0 if result['verified'] else 1)
    else:
        overrides=profile_overrides(args.profile)
        if args.data_dir is not None: overrides['shared_data_dir']=args.data_dir
        if args.raw_source is not None:overrides.update(raw_source=args.raw_source,traffic_mode='raw',raw_demo_mode=False)
        if args.start is not None:overrides['raw_start']=args.start
        if args.end is not None:overrides['raw_end']=args.end
        if args.no_benchmark:overrides['benchmark_enabled']=False
        if args.benchmark_model is not None:overrides['benchmark_model']=args.benchmark_model
        if args.benchmark_only:
            if args.no_benchmark: p.error('--benchmark-only cannot be combined with --no-benchmark')
            from r11_benchmark import run_benchmark_only
            result=run_benchmark_only(args.project,overrides)
        else:
            result=run(args.project,overrides,args.check,args.smoke_test)
        print(json.dumps(pa.plain_json(result),ensure_ascii=False,indent=2))
        if result.get('state') in {'RUN_BLOCKED_BEFORE_RAW','BENCHMARK_ONLY_BLOCKED'}:
            sys.exit(2)  # Not a successful measurement attempt; callers must stop.
