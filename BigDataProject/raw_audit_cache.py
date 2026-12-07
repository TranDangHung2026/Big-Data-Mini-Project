"""Reuse an audited local snapshot only after rehashing all selected input bytes.
No pickle, extraction, network, data writes or metadata-only cache acceptance.
A cache hit is a computational reuse, not independent acquisition verification.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import hashlib, io, json, platform, time, zipfile
from pathlib import Path, PurePosixPath
import numpy as np
import pandas as pd
import raw_pipeline as rp
import project_analysis as pa
import r6_audits as r6
from raw_contract import parse_commit

VERSION = 'R13-consumed-content-cache-v1'
OUTPUTS = ('raw_file_inventory.csv', 'raw_rejected_examples.csv',
           'raw_node_coverage.csv', 'raw_hourly_statistics.csv', 'raw_statistics.csv',
           'raw_geometry_snapshot.json', 'raw_observations_audit.json',
           'raw_temporal_coverage.json', 'raw_off_grid_batches.csv',
           'raw_hour_coverage.csv', 'raw_daily_coverage.csv', 'raw_batch_gaps.csv',
           'raw_rejection_counts.csv','raw_openlr_quarantine.csv','raw_openlr_versions.csv',
           'raw_identity_epochs.csv','raw_identity_changes.csv','raw_identity_drift.json',
           'raw_epoch_statistics.csv','raw_epoch_geometry.json','raw_epoch_report.json')
RAW_KEYS = ('raw_topology_version','raw_start','raw_end','raw_speed_unit',
            'raw_min_confidence','raw_max_batch_lag_seconds','raw_max_line_bytes',
            'raw_max_bytes','raw_max_rows','raw_expected_interval_seconds',
            'raw_coverage_timezone')
CODE_FILES = ('r11_storage.py','raw_audit_cache.py','raw_pipeline.py','raw_contract.py','data_quality.py',
              'project_analysis.py','r5_audits.py','r6_audits.py','r7_support.py','r9_identity.py','r10_identity.py')
MAX_CACHE_BYTES = 512 * 1024**2


def _digest(data): return hashlib.sha256(data).hexdigest()


def input_key(path, master, cfg):
    """Full streaming SHA-256 of each selected payload and COMMITTED bytes."""
    s = rp.RawSource(path)
    lower, upper = r6.aware(cfg['raw_start']), r6.aware(cfg['raw_end'])
    signatures = []; raw_bytes = 0
    try:
        guard = r6._fingerprint_source(s)
        expected_guard = cfg.get('raw_window_context', {}).get('source_metadata_fingerprint')
        if expected_guard and guard != expected_guard:
            raise RuntimeError('Raw changed before cache verification; restart this run.')
        for name in s.names:
            marker = str(PurePosixPath(name).parent / 'COMMITTED.json')
            if not s.exists(marker): continue
            with s.open(marker) as f:
                marker_bytes = f.read(1024**2 + 1)
            if len(marker_bytes) > 1024**2: raise ValueError('Oversized COMMITTED metadata')
            meta = rp.strict_json(marker_bytes.decode('utf-8-sig'))
            if not isinstance(meta, dict): raise ValueError('Invalid COMMITTED object')
            if meta.get('topology_version') != cfg['raw_topology_version']: continue
            parse_commit(meta, expected_topology=cfg['raw_topology_version'])
            stamp = r6.aware(meta['batch_timestamp'])
            if not lower <= stamp < upper: continue
            h = hashlib.sha256(); size = 0
            with s.open(name) as f:
                while True:
                    block = f.read(1024**2)
                    if not block: break
                    size += len(block); raw_bytes += len(block)
                    if raw_bytes > cfg.get('raw_max_bytes', 20*1024**3):
                        raise ValueError('raw_max_bytes exceeded during cache verification')
                    h.update(block)
            signatures.append((name, stamp.isoformat(), size, h.hexdigest(), _digest(marker_bytes)))
        s.assert_unchanged()
    finally: s.close()
    if not signatures: raise ValueError('No selected committed raw for cache/audit')
    return _identity_key(path,master,cfg,guard,signatures),guard,len(signatures),raw_bytes


def _identity_key(path,master,cfg,guard,signatures):
    root = Path(__file__).resolve().parent
    identity = {'version': VERSION, 'source_path': str(Path(path).resolve()),
                'source_guard': guard, 'selected_payloads': signatures,
                'master_sha256': _digest(master.to_csv(index=False,lineterminator='\n').encode('utf-8')),
                'config': {key:cfg.get(key) for key in RAW_KEYS},
                'code_sha256': {name: pa.digest(root/name) for name in CODE_FILES},
                'runtime': {'python':platform.python_version(), 'pandas':pd.__version__, 'numpy':np.__version__}}
    key = _digest(json.dumps(identity,sort_keys=True,ensure_ascii=False,allow_nan=False).encode('utf-8'))
    return key


def key_from_receipt(path,master,cfg,receipt):
    """Use exact bytes consumed by a successful audit, not a metadata-only key."""
    if receipt.get('audit_complete') is not True or receipt.get('version')!='R13-consumed-content-receipt':
        raise ValueError('Missing successful consumed-content receipt')
    signatures=receipt.get('selected_payloads')
    if not isinstance(signatures,list) or not signatures:raise ValueError('Empty consumed-content receipt')
    seen=set()
    for row in signatures:
        if not isinstance(row,(tuple,list)) or len(row)!=5:raise ValueError('Invalid consumed-content signature')
        name,stamp,size,payload_hash,marker_hash=row
        if not isinstance(name,str) or name in seen:raise ValueError('Duplicate/invalid consumed raw name')
        if PurePosixPath(name).is_absolute() or '..' in PurePosixPath(name).parts:raise ValueError('Invalid consumed raw path')
        seen.add(name);r6.aware(stamp)
        if type(size) is not int or size<0:raise ValueError('Invalid consumed raw size')
        for h in (payload_hash,marker_hash):
            if not isinstance(h,str) or len(h)!=64 or any(c not in '0123456789abcdef' for c in h):
                raise ValueError('Invalid consumed content digest')
    if receipt.get('selected_files')!=len(signatures) or receipt.get('raw_bytes')!=sum(x[2] for x in signatures):
        raise ValueError('Consumed content totals disagree')
    guard=receipt.get('source_guard')
    if not isinstance(guard,str) or len(guard)!=64:raise ValueError('Missing consumed snapshot guard')
    if r6.source_fingerprint(path)!=guard:raise RuntimeError('Raw changed after full audit; refusing cache publication')
    return _identity_key(path,master,cfg,guard,signatures),guard,len(signatures),receipt['raw_bytes']


def _read_cache(path, key):
    """Validate every member before publishing any restored output."""
    with zipfile.ZipFile(path) as z:
        infos = z.infolist(); names = [i.filename for i in infos]
        if len(names) != len(set(names)) or set(names) != set(OUTPUTS)|{'cache_manifest.json'}:
            raise ValueError('Cache has unexpected or duplicate members')
        if sum(i.file_size for i in infos) > MAX_CACHE_BYTES:
            raise ValueError('Cache exceeds memory safety bound')
        meta = json.loads(z.read('cache_manifest.json').decode('utf-8'))
        if not isinstance(meta,dict): raise ValueError('Invalid cache manifest object')
        if meta.get('version') != VERSION or meta.get('input_key') != key:
            return None
        if set(meta.get('outputs',{})) != set(OUTPUTS): raise ValueError('Cache output inventory mismatch')
        data = {}
        for name in OUTPUTS:
            content = z.read(name); declared = meta['outputs'][name]
            if len(content) != declared.get('bytes') or _digest(content) != declared.get('sha256'):
                raise ValueError('Cache checksum mismatch: '+name)
            data[name] = content
        schema = meta.get('statistics_dtypes', {})
        if not schema or not set(schema.values()).issubset({'int64','float64','object','bool','str'}):
            raise ValueError('Unsupported statistics cache schema')
        frame = pa.read_csv(io.BytesIO(data['raw_statistics.csv']),encoding='utf-8-sig',
                            dtype=schema, float_precision='round_trip')
        object_columns=meta.get('statistics_objects',{})
        if set(object_columns)!={c for c,d in schema.items() if d=='object'}:
            raise ValueError('Cache object-column schema mismatch')
        for column,tokens in object_columns.items():
            if len(tokens)!=len(frame): raise ValueError('Cache text-column length mismatch')
            values=[]
            for token in tokens:
                if token==['none']: values.append(None)
                elif token==['nan']: values.append(float('nan'))
                elif (isinstance(token,list) and len(token)==2 and token[0]=='value'
                      and type(token[1]) in (str,int,float,bool)): values.append(token[1])
                else: raise ValueError('Invalid cache text value')
            frame[column]=pd.Series(values,dtype=object)
        report = json.loads(data['raw_observations_audit.json'].decode('utf-8-sig'))
        geometries = json.loads(data['raw_geometry_snapshot.json'].decode('utf-8-sig'))
        if frame.empty or int(frame.n_observations.sum()) != report['valid_unique_observations']:
            raise ValueError('Cached observation counts mismatch')
        if not report.get('raw_observation_audit_passed'):
            raise ValueError('Cache lacks successful raw audit')
        return frame, report, geometries, data


def _write_bytes(folder, name, data):
    p=pa.outpath(folder,name); temporary=p.with_name(p.name+'.tmp')
    try: temporary.write_bytes(data); temporary.replace(p)
    finally: temporary.unlink(missing_ok=True)


def audit_with_cache(path, master, folder, cfg):
    """Return the same three audit objects plus cache provenance.
    Miss/corruption => full validation, never fallback to old research aggregates.
    New batches currently trigger a complete audit, not partial deduplication.
    """
    start = time.perf_counter(); folder = Path(folder)
    enabled = cfg.get('reuse_raw_audit_cache', True)
    if type(enabled) is not bool: raise ValueError('reuse_raw_audit_cache must be boolean')
    if not enabled:
        values = rp.audit_batches(path,master,folder,cfg)
        info={'status':'DISABLED_FULL_AUDIT','cache_hit':False,'input_bytes_modified':False}
        pa.write_json(folder,'raw_audit_cache_status.json',info)
        return (*values, info)
    cache=folder/'raw_audit_cache.zip';reason='ABSENT'
    key=guard=None;count=byte_count=0;hashing_seconds=0.0
    # Cold audit already hashes the consumed stream. Existing caches still require
    # a complete, independent byte rehash before anything can be restored.
    prehashed=cache.is_file()
    if prehashed:
        key,guard,count,byte_count=input_key(path,master,cfg)
        hashing_seconds=time.perf_counter()-start
    restored = None
    if cache.is_file():
        try:
            restored = _read_cache(cache,key)
            reason = 'INPUT_OR_CODE_CHANGED' if restored is None else 'CONTENT_VERIFIED'
        except (OSError,ValueError,KeyError,TypeError,zipfile.BadZipFile,EOFError,UnicodeError,RuntimeError) as exc:
            reason = 'CACHE_INVALID_'+type(exc).__name__
    if restored is not None:
        frame,report,geometries,data = restored
        if r6.source_fingerprint(path)!=guard:
            raise RuntimeError('Raw changed while restoring audit cache; restart this run')
        for name,content in data.items(): _write_bytes(folder,name,content)
        info={'status':'REUSED_CONTENT_VERIFIED','cache_hit':True,'reason':reason}
        pa.write_json(folder,'raw_processing_profile.json',{'status':'REUSED_VALIDATED_CACHE','input_hashing_seconds':hashing_seconds,
            'raw_bytes_rewritten':False,'interpretation':'No new payload parsing; original audit profiles are not new timing measurements'})
    else:
        receipt={}
        frame,report,geometries=rp.audit_batches(path,master,folder,cfg,content_receipt=receipt)
        audited=key_from_receipt(path,master,cfg,receipt)
        if prehashed and audited!=(key,guard,count,byte_count):
            raise RuntimeError('Raw consumed bytes differ from prehash; refusing cache publication')
        key,guard,count,byte_count=audited
        data={name:(folder/name).read_bytes() for name in OUTPUTS}
        def pack_object(value):
            if value is None:return ['none']
            if isinstance(value,np.generic):value=value.item()
            if isinstance(value,float) and np.isnan(value):return ['nan']
            if type(value) not in (str,int,float,bool): raise ValueError('Unsupported statistics object')
            return ['value',value]
        meta={'version':VERSION,'input_key':key,
              'statistics_objects':{col:[pack_object(x) for x in frame[col]]
                                    for col in frame if str(frame[col].dtype)=='object'},
              'statistics_dtypes':{k:str(v) for k,v in frame.dtypes.items()},
              'outputs':{name:{'bytes':len(content),'sha256':_digest(content)} for name,content in data.items()}}
        candidate=cache.with_name(cache.name+'.tmp')
        try:
            with zipfile.ZipFile(candidate,'w',zipfile.ZIP_DEFLATED) as z:
                for name,content in data.items(): z.writestr(name,content)
                z.writestr('cache_manifest.json',json.dumps(meta,sort_keys=True,allow_nan=False))
            # Readback must succeed before committing the new cache.
            if _read_cache(candidate,key) is None: raise RuntimeError('New cache failed readback')
            candidate.replace(cache)
        finally: candidate.unlink(missing_ok=True)
        info={'status':'FULL_AUDIT_CACHE_CREATED','cache_hit':False,'reason':reason}
    info.update(payload_read_passes=(1 if restored is not None or not prehashed else 2),
                hash_basis=('FULL_REHASH_BEFORE_CACHE_RESTORE' if restored is not None else 'EXACT_BYTES_CONSUMED_BY_FULL_AUDIT'),
                cold_preliminary_payload_scan_avoided=not prehashed,
                cache_sha256=pa.digest(cache), input_key=key, selected_files_fully_hashed=count,
                raw_bytes_hashed=byte_count, input_hashing_seconds=hashing_seconds,
                total_seconds=time.perf_counter()-start,input_bytes_modified=False,
                policy='Rehash actual payload + marker bytes, effective master, audit code, config and runtime. No metadata-only hit; no pickle.',
                qualification='Computational reuse of local validation; not evidence of authenticated acquisition.')
    pa.write_json(folder,'raw_audit_cache_status.json',info)
    return frame,report,geometries,info
