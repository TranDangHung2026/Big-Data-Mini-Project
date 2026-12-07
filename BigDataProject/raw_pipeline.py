"""R6: read committed local TomTom Flow Segment JSONL batches without extracting ZIPs.
Input files are read-only. SQLite audit working state lives in OS TEMP; published files
are flat in results/. Never combine v1/v2 or relabel a returned OpenLR.
"""
from __future__ import annotations
import csv, gzip, hashlib, io, json, math, sqlite3, tempfile, zipfile, time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path, PurePosixPath
import numpy as np
import pandas as pd
import project_analysis as pa
import data_quality as dq
import r9_identity as identity
import r10_identity as epoch10
from raw_contract import parse_commit, RawFrames, CONTRACT_VERSION


def strict_json(text):
    def bad(value): raise ValueError('Non-finite JSON literal: ' + value)
    return json.loads(text, parse_constant=bad)


def utc_ns(value):
    return dq.raw_timestamp(value, 'iso8601', '')


def number(value, name, lo, hi):
    if isinstance(value, bool): raise ValueError(name + ': boolean is not a measurement')
    val = float(value)
    if not math.isfinite(val) or not lo <= val <= hi: raise ValueError('invalid_' + name)
    return val


class RawSource:
    """Read-only directory or ZIP (Google Drive download), no extraction.
    ZIP member paths are never written to disk. Duplicate member names are rejected.
    """
    def __init__(self, path):
        self.path = Path(path).expanduser().resolve()
        if not self.path.exists(): raise FileNotFoundError(self.path)
        self.z = None
        if self.path.is_dir():
            self.names = sorted(p.relative_to(self.path).as_posix() for p in self.path.rglob('responses.jsonl') if p.is_file() and not p.is_symlink())
        elif zipfile.is_zipfile(self.path):
            self.z = zipfile.ZipFile(self.path)
            names = self.z.namelist()
            if len(names) != len(set(names)): self.z.close(); raise ValueError('ZIP contains duplicate member names')
            if any(PurePosixPath(n).is_absolute() or '..' in PurePosixPath(n).parts for n in names):
                self.z.close(); raise ValueError('Unsafe ZIP member path')
            self.names = sorted(n for n in names if PurePosixPath(n).name == 'responses.jsonl')
        else:
            raise ValueError('R6 raw_source must be a LOCAL folder or ZIP with responses.jsonl and COMMITTED.json; SQLite sync caches are not used')
        self.start_signature = self.signature(self.path) if self.z else None
        self.directory_state = self.directory_signature() if self.path.is_dir() else None

    def directory_signature(self):
        state = {}
        for name in self.names:
            for item in (name, str(PurePosixPath(name).parent / 'COMMITTED.json')):
                p = self.path / item
                if p.is_file(): state[item] = self.signature(p)
        return state

    def assert_unchanged(self):
        if self.directory_state is not None:
            current = sorted(p.relative_to(self.path).as_posix() for p in self.path.rglob('responses.jsonl')
                             if p.is_file() and not p.is_symlink())
            if current != self.names or self.directory_signature() != self.directory_state:
                raise RuntimeError('Local batch snapshot changed during audit. Finish download/extraction before running.')

    @staticmethod
    def signature(path):
        s=Path(path).stat(); return (s.st_size, s.st_mtime_ns)

    def exists(self, name):
        if self.z: return name in self.z.NameToInfo
        p=(self.path/name).resolve()
        return self.path in p.parents and p.is_file() and not (self.path/name).is_symlink()

    @contextmanager
    def open(self, name):
        if self.z:
            info=self.z.getinfo(name)
            if info.file_size>100*1024*1024: raise ValueError('Single raw batch exceeds 100 MiB safety limit')
            with self.z.open(info) as f: yield f
        else:
            p=(self.path/name).resolve()
            if self.path not in p.parents: raise ValueError('Raw path escapes input root')
            before=self.signature(p)
            with p.open('rb') as f: yield f
            if self.signature(p)!=before: raise RuntimeError('Raw input changed while reading: '+name)

    def metadata_bytes(self,name):
        """Read original marker bytes once; do not confuse them with canonical JSON."""
        with self.open(name) as f:
            text=f.read(1024*1024+1)
            if len(text)>1024*1024: raise ValueError('Oversized metadata JSON')
        return strict_json(text.decode('utf-8-sig')), text

    def small_json(self,name):
        return self.metadata_bytes(name)[0]

    def close(self):
        if self.z:
            self.z.close()
            if self.signature(self.path)!=self.start_signature: raise RuntimeError('ZIP changed during audit')


def decode_record(rec, master_index, batch_ns, cfg):
    """Schema observed in the user's Drive: node_id/request_timestamp/http_status/body.flowSegmentData."""
    if not isinstance(rec,dict):raise ValueError('record_not_object')
    node=str(rec.get('node_id',''))
    if node not in master_index: raise ValueError('unknown_node')
    if rec.get('http_status')!=200: raise ValueError('http_not_200')
    body=rec.get('body')
    if isinstance(body,str): body=strict_json(body)
    if not isinstance(body,dict) or not isinstance(body.get('flowSegmentData'),dict): raise ValueError('missing_flowSegmentData')
    flow=body['flowSegmentData']; m=master_index[node]
    lr=flow.get('openlr','')
    if not lr or lr != m['openlr']: raise ValueError('returned_openlr_mismatch')
    ts=utc_ns(rec['request_timestamp'])
    if not batch_ns-5_000_000_000 <= ts <= batch_ns+cfg.get('raw_max_batch_lag_seconds',600)*1_000_000_000:
        raise ValueError('request_timestamp_outside_batch_window')
    speed=number(flow.get('currentSpeed'), 'speed',0,160)
    free=number(flow.get('freeFlowSpeed'), 'free_flow_speed',0,200)
    confidence=number(flow.get('confidence'), 'confidence',0,1)
    if confidence < cfg.get('raw_min_confidence',0.5): raise ValueError('low_confidence')
    if cfg.get('raw_speed_unit','KMPH')!='KMPH': raise ValueError('Only explicitly declared KMPH input is supported')
    closed=flow.get('roadClosure',False)
    if not isinstance(closed,bool): raise ValueError('invalid_road_closure_boolean')
    coordinate_obj=flow.get('coordinates',{})
    if not isinstance(coordinate_obj,dict):raise ValueError('invalid_coordinates_object')
    coords=coordinate_obj.get('coordinate',[])
    if not isinstance(coords,list) or len(coords)<2: raise ValueError('missing_geometry')
    pts=[]
    for p in coords:
        if not isinstance(p,dict):raise ValueError('invalid_coordinate_point')
        lat=number(p.get('latitude'),'latitude',-90,90);lon=number(p.get('longitude'),'longitude',-180,180)
        if not pts or pts[-1]!=[lon,lat]:pts.append([lon,lat])
    if len(pts)<2: raise ValueError('degenerate_geometry')
    geometry=json.dumps(pts,separators=(',',':'))
    # Deterministic payload at the scheduled batch key. Identical speed at OTHER times is retained.
    payload=json.dumps([lr,speed,free,confidence,closed,pts],separators=(',',':'))
    return node,ts,lr,speed,free,confidence,int(closed),geometry,hashlib.sha256(payload.encode()).hexdigest()


def audit_batches(path, master, folder, cfg, *, content_receipt=None):
    required={'node_id','openlr','selection_design_signature'}
    if not required.issubset(master):raise ValueError('Master missing identity/version columns')
    if master.node_id.duplicated().any() or master.openlr.isna().any():raise ValueError('Master identities are ambiguous')
    idx=master.set_index('node_id').to_dict('index')
    version=cfg.get('raw_topology_version','N225-v2-identity-overlay')
    if not version:raise ValueError('Select an explicit raw_topology_version')
    lower=utc_ns(cfg['raw_start']) if cfg.get('raw_start') else None
    upper=utc_ns(cfg['raw_end']) if cfg.get('raw_end') else None
    if lower is not None and upper is not None and lower>=upper:raise ValueError('raw_start must precede raw_end')
    started=time.perf_counter()
    counts=Counter(); rejection_counts=Counter(); inventory=[]; rejected=[]; latest={}; geo_hashes={}; total_bytes=0
    source=RawSource(path)
    consumed_signatures=[]
    if content_receipt is not None: content_receipt.clear()
    try:
        import r6_audits
        source_guard=r6_audits._fingerprint_source(source)
        expected_guard=cfg.get('raw_window_context',{}).get('source_metadata_fingerprint')
        if expected_guard and source_guard!=expected_guard:
            raise RuntimeError('Raw changed before full audit; freeze a new run.')
        with tempfile.TemporaryDirectory(prefix='co5135_r4_raw_') as tmp:
            con=sqlite3.connect(str(Path(tmp)/'audit.sqlite'))
            try:
                from r11_storage import ObservationStore
                store=ObservationStore(con)
                identity.create_tables(con)
                epoch10.create_tables(con)
                for name in source.names:
                    marker=str(PurePosixPath(name).parent/'COMMITTED.json')
                    if not source.exists(marker): counts['uncommitted_files_skipped']+=1; continue
                    meta,marker_bytes=source.metadata_bytes(marker)
                    if not isinstance(meta,dict):raise ValueError('COMMITTED metadata must be an object')
                    if meta.get('topology_version')!=version: counts['other_version_batches_skipped']+=1;continue
                    commit_info=parse_commit(meta, expected_topology=version)
                    batch_ns=utc_ns(meta['batch_timestamp'])
                    if (lower is not None and batch_ns<lower) or (upper is not None and batch_ns>=upper):
                        counts['outside_window_batches_skipped']+=1;continue
                    if not commit_info.time_recorded: counts['batches_without_recorded_commit_time']+=1
                    n=accepted=0; seen_nodes=set()
                    # One indexed lookup per batch, not one SELECT for every observation.
                    existing={node:(payload,conflict) for node,payload,conflict in con.execute(
                        'SELECT node,payload,conflict FROM obs WHERE batch=?',(batch_ns,))}
                    inserts=[];conflict_nodes=set();quarantined=[]
                    remaining=cfg.get('raw_max_bytes',20*1024**3)-total_bytes
                    if remaining<=0: raise ValueError('raw_max_bytes exceeded')
                    with source.open(name) as stream:
                        frames=RawFrames(stream, max_record_bytes=cfg.get('raw_max_line_bytes',1048576),
                                         max_bytes=remaining)
                        for n,line in frames:
                            counts['input_rows']+=1
                            if counts['input_rows']>cfg['raw_max_rows']:raise ValueError('raw_max_rows exceeded; select a narrower window')
                            node='';rec=None
                            try:
                                rec=strict_json(line.decode('utf-8-sig'))
                                if not isinstance(rec,dict):raise ValueError('record_not_object')
                                node=str(rec.get('node_id',''))
                                seen_nodes.add(node)
                                vals=decode_record(rec,idx,batch_ns,cfg)
                                node,ts,lr,speed,free,confidence,closed,geom,payload=vals
                                old=existing.get(node)
                                if old:
                                    if old[0]==payload:counts['duplicate_identical_records']+=1
                                    else:
                                        counts['conflicting_duplicate_records']+=1
                                        conflict_nodes.add(node)
                                else:
                                    inserts.append((node,batch_ns,ts,lr,speed,free,confidence,closed,geom,payload))
                                    existing[node]=(payload,0)
                                accepted+=1
                            except (ValueError,TypeError,KeyError,UnicodeDecodeError,OverflowError) as exc:
                                reason=str(exc);counts['rejected_rows']+=1;counts['reject:'+reason]+=1
                                identity.rejection_counter_add(rejection_counts,node,reason,batch_ns)
                                if reason=='returned_openlr_mismatch':
                                    evidence=identity.inspect_mismatch(rec,idx,batch_ns,cfg,name,n,decode_record)
                                    if evidence is not None:quarantined.append(evidence)
                                    epoch10.record_quarantine(con,rec,idx,batch_ns,cfg,decode_record)
                                if len(rejected)<500:rejected.append({'file':name,'line':n,'node_id':node,'reason':reason})
                    total_bytes+=frames.bytes_read
                    consumed_signatures.append((name,r6_audits.aware(meta['batch_timestamp']).isoformat(),
                        frames.bytes_read,frames.digest.hexdigest(),hashlib.sha256(marker_bytes).hexdigest()))
                    counts['files_with_literal_newline_separators']+=int(frames.escaped_separators>0)
                    con.executemany('INSERT INTO identity_quarantine VALUES(?,?,?,?,?,?,?,?,?,?)',quarantined)
                    store.insert_batch(inserts,conflict_nodes,batch_ns)
                    counts['committed_files_scanned']+=1
                    if counts['committed_files_scanned'] == 1 or counts['committed_files_scanned'] % 250 == 0:
                        print(f"RAW local: {counts['committed_files_scanned']:,} batches; {counts['input_rows']:,} records. No network.", flush=True)
                    inventory.append({'file':name,'batch_timestamp_utc':pd.Timestamp(batch_ns,tz='UTC').isoformat(),
                        'version':version,'sha256':frames.digest.hexdigest(),
                        'raw_framing':frames.framing,'record_locator':'logical_record_number',
                        **commit_info.audit_fields(),'marker_sha256':hashlib.sha256(json.dumps(meta,sort_keys=True).encode()).hexdigest(),
                        'rows_read':n,'accepted_records_before_dedup':accepted,'distinct_nodes_returned':len(seen_nodes),
                        'expected_nodes':len(master),'collector_reported_valid':meta.get('valid'),
                        'missing_expected_node_count':len(set(idx)-seen_nodes),
                        'commit_semantics':'collector marker assertion; completion time not inferred; not authenticated API evidence'})
                if not inventory:raise ValueError('No committed batches of the selected version/window found. Point raw_source to the downloaded workspace or its ZIP, not an aggregate CSV.')
                conflicts=store.remove_conflicts()
                ingest_seconds=time.perf_counter()-started
                stats=[]; hourly=[];quality=[]
                # PRIMARY KEY starts with node: queries do not repeatedly scan the whole raw file.
                for node in sorted(idx):
                    t=pd.read_sql_query('SELECT batch,ts,lr,speed,free,confidence,closed,geom FROM obs WHERE node=? ORDER BY ts',con,params=(node,))
                    if t.empty:
                        quality.append({'node_id':node,'n_observations':0,'batch_coverage_pct':0.0});continue
                    x=t.speed.to_numpy(float);f=t.free.to_numpy(float)
                    st={'node_id':node,'openlr':idx[node]['openlr'],'selection_design_signature':idx[node]['selection_design_signature'],
                        'mean_speed':float(x.mean()),'speed_median':float(np.median(x)),
                        'speed_std':float(x.std(ddof=1)) if len(x)>1 else None,'speed_min':float(x.min()),'speed_max':float(x.max()),
                        'mean_free_flow_speed':float(f.mean()),'mean_speed_ratio':float(np.mean(x[f>0]/f[f>0])) if (f>0).any() else None,
                        'n_observations':len(t),'first_timestamp':pd.Timestamp(int(t.ts.min()),tz='UTC').isoformat(),
                        'last_timestamp':pd.Timestamp(int(t.ts.max()),tz='UTC').isoformat(),
                        'closed_observations':int(t.closed.sum()),'mean_confidence':float(t.confidence.mean()),
                        'speed_semantics':'currentSpeed in declared KMPH; freeFlowSpeed is NOT legal maxspeed'}
                    for key in ['district','road_name']:
                        if key in idx[node]:st[key]=idx[node][key]
                    stats.append(st)
                    latest_row=t.iloc[-1];geom=str(latest_row.geom)
                    latest[node]={'openlr':idx[node]['openlr'],'coordinates':json.loads(geom),'timestamp':st['last_timestamp'],
                        'geometry_sha256':hashlib.sha256(geom.encode()).hexdigest(),'distinct_geometry_count':int(t.geom.nunique())}
                    # Hours are explicitly Asia/Ho_Chi_Minh, not the machine timezone.
                    t['local_hour']=pd.to_datetime(t.ts,unit='ns',utc=True).dt.tz_convert('Asia/Ho_Chi_Minh').dt.strftime('%Y-%m-%dT%H:00:00+07:00')
                    for hour,g in t.groupby('local_hour'):
                        hourly.append({'node_id':node,'local_hour':hour,'mean_speed':float(g.speed.mean()),'n_observations':len(g)})
                    quality.append({'node_id':node,'n_observations':len(t),'batch_coverage_pct':100*len(t)/len(set(i['batch_timestamp_utc'] for i in inventory)),
                        'distinct_geometry_count':int(t.geom.nunique()),'same_period_as_supplied_aggregate':'not_assumed'})
                frame=pd.DataFrame(stats)
                if frame.empty:raise ValueError('All raw records were rejected; do not fall back silently to old aggregates')
                unique_batches=con.execute('SELECT COUNT(DISTINCT batch) FROM obs').fetchone()[0]
                total=int(frame.n_observations.sum())
                report={**dict(counts),'conflicting_keys_removed':conflicts,'valid_unique_observations':total,
                    'valid_nodes':len(frame),'unique_batch_timestamps':unique_batches,'source_path':str(Path(path).resolve()),
                    'marker_contract':CONTRACT_VERSION,
                    'missing_commit_time_policy':'Accept observed legacy marker schema; do not invent a completion timestamp.',
                    'raw_framing_policy':'Split actual newlines or literal backslash-n OUTSIDE JSON strings; retain original file SHA-256.',
                    'rejected_example_location':'line denotes logical record index when escaped delimiters are used',
                    'selected_topology_version':version,'raw_speed_unit_declared':cfg.get('raw_speed_unit','KMPH'),
                    'raw_start_inclusive':cfg.get('raw_start',''),'raw_end_exclusive':cfg.get('raw_end',''),
                    'first_observation_utc':frame.first_timestamp.min(),'last_observation_utc':frame.last_timestamp.max(),
                    'inventory_sha256':hashlib.sha256(json.dumps(inventory,sort_keys=True).encode()).hexdigest(),
                    'status':'AUDITED_WITH_EXCLUSIONS' if counts['rejected_rows'] or conflicts else 'AUDITED',
                    'raw_observation_audit_passed':True,'acquisition_provenance_verified':False,
                    'API_family_observed':'TomTom Flow Segment Data (body.flowSegmentData)',
                    'collection_scope':'Selected committed batches; NOT a claim that every Google Drive batch was downloaded',
                    'unit_note':'Unit comes from explicit raw_speed_unit; response body itself does not carry a unit field',
                    'temporal_caveat':'Repeated polls are not independent traffic probes; no effective sample-size claim'}
                pa.write_csv(folder,'raw_file_inventory.csv',pd.DataFrame(inventory))
                pa.write_csv(folder,'raw_rejected_examples.csv',pd.DataFrame(rejected,columns=['file','line','node_id','reason']))
                pa.write_csv(folder,'raw_node_coverage.csv',pd.DataFrame(quality))
                pa.write_csv(folder,'raw_hourly_statistics.csv',pd.DataFrame(hourly))
                pa.write_csv(folder,'raw_statistics.csv',frame)
                pa.write_json(folder,'raw_geometry_snapshot.json',latest)
                source.assert_unchanged()
                import r5_audits
                report['temporal_coverage'] = r5_audits.temporal_coverage(pd.DataFrame(inventory), cfg, folder)
                import r6_audits
                report['node_schedule_coverage'] = r6_audits.coverage_denominators(
                    con, master, quality, report['temporal_coverage'], cfg, folder)
                report['identity_drift'] = identity.build_reports(con,master,folder,cfg,rejection_counts)
                report['epoch_statistics'] = epoch10.export_epoch_statistics(con,master,folder,cfg,report['identity_drift'])
                report['source_snapshot_unchanged_during_audit'] = True
                pa.write_json(folder,'raw_observations_audit.json',report)
                profile={**store.metrics(),'ingest_seconds':ingest_seconds,'total_audit_seconds':time.perf_counter()-started,
                    'sqlite_scratch_bytes':(Path(tmp)/'audit.sqlite').stat().st_size,
                    'scope':'Computational profile only, not a Spark solver time or measured speedup against R10'}
                pa.write_json(folder,'raw_processing_profile.json',profile)
                source.assert_unchanged()
                if content_receipt is not None:
                    content_receipt.update(version='R13-consumed-content-receipt',source_guard=source_guard,
                        selected_payloads=consumed_signatures,selected_files=len(consumed_signatures),
                        raw_bytes=total_bytes,audit_complete=True)
                return frame,report,latest
            finally:con.close()
    finally:source.close()


def temporal_correlations(folder, traffic_nodes):
    p=Path(folder)/'raw_hourly_statistics.csv'
    if not p.is_file() or traffic_nodes.empty:return
    h=pa.read_csv(p).merge(traffic_nodes[['node_id','pagerank_mean']],on='node_id',validate='many_to_one')
    rows=[]
    for hour,g in h.groupby('local_hour'):
        for r in pa.correlations(g.rename(columns={'mean_speed':'speed_kmh'}),['pagerank_mean'],'speed_kmh','hour:'+hour):
            r['observation_weighting']='one node per hour; within-node arithmetic mean';rows.append(r)
    pa.write_csv(folder,'traffic_hourly_correlations.csv',pd.DataFrame(rows))


def load_source_master(path, fallback, folder, policy='source_if_unique'):
    """Use the explicitly selected v2 master from the same downloaded workspace.
    Different masters with the same filename are ambiguous and fail closed.
    """
    if policy not in {'source_if_unique','packaged'}:raise ValueError('Invalid raw_master_policy')
    target='master_core_N225_v2_logical.csv';path=Path(path).resolve();matches=[]
    if policy=='source_if_unique':
        if path.is_dir():
            for p in sorted(path.rglob(target)):
                if p.is_file() and not p.is_symlink():
                    before=RawSource.signature(p);content=p.read_bytes()
                    if before!=RawSource.signature(p):raise RuntimeError('Master changed during read')
                    matches.append((str(p),content))
        elif zipfile.is_zipfile(path):
            with zipfile.ZipFile(path) as z:
                for n in z.namelist():
                    if PurePosixPath(n).name==target:
                        if z.getinfo(n).file_size>5*1024*1024:raise ValueError('Unexpectedly large master file')
                        matches.append((n,z.read(n)))
    hashes={hashlib.sha256(content).hexdigest() for _,content in matches}
    if len(hashes)>1:raise ValueError('Multiple different v2 masters found. Select ONE run folder/ZIP; do not mix collection snapshots.')
    if matches:
        master=pa.read_csv(io.BytesIO(matches[0][1]),dtype=str,keep_default_na=False)
        origin=matches[0][0];selected_hash=next(iter(hashes))
    else:
        master=fallback.copy();origin='packaged master; raw workspace did not supply a unique v2 master or policy=packaged'
        selected_hash=hashlib.sha256(master.to_csv(index=False).encode()).hexdigest()
    if not {'node_id','openlr','selection_design_signature'}.issubset(master):raise ValueError('Master contract incomplete')
    if master.node_id.duplicated().any() or master.node_id.astype(str).eq('').any() or master.openlr.astype(str).eq('').any():raise ValueError('Master identities invalid')
    info={'policy':policy,'origin':origin,'sha256':selected_hash,'nodes':len(master),
          'raw_identity_check':'Each returned OpenLR must equal the selected master; no node-ID-only joins',
          'signature_semantics':'selection_design_signature comes from selected master, not asserted as present in raw response'}
    pa.write_csv(folder,'traffic_master_effective.csv',master);pa.write_json(folder,'raw_master_selection.json',info)
    return master,info
