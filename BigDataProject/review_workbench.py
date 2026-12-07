"""R13 offline, hash-bound review editor. Never approves or applies decisions.
Only verified outputs of one finished full run are read. Browser exports remain
reviewer assertions and must pass the existing Python validators on the next run.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import argparse, csv, hashlib, io, json, math, os
from pathlib import Path
from datetime import datetime, timezone
import project_analysis as pa
import runtime_guard as guard
from shapely import wkt

REQUIRED = ('vertices_enriched.csv','raw_geometry_snapshot.json','mapping_effective.csv',
            'mapping_qa_effective.csv','mapping_review_template.csv',
            'mapping_corrections_template.csv','topology_corrections_template.csv')
OPTIONAL = ('mapping_alternative_candidates.csv','mapping_spatial_reaudit.csv',
            'topology_single_edge_priority.csv')
MAX_FILE_BYTES = 64 * 1024**2
MAX_TOTAL_BYTES = 128 * 1024**2
MODES = {'approval': ('mapping_review_template.csv','reviewed_mapping.csv'),
         'replacement': ('mapping_corrections_template.csv','reviewed_mapping_corrections.csv'),
         'topology': ('topology_corrections_template.csv','reviewed_topology_corrections.csv')}
MUTABLE = {'decision','action','direction_verified','segment_identity_verified',
           'junction_connectivity_verified','reviewer','reviewed_at','evidence','proposed_vertex_ids'}


def _folder(path):
    p=Path(path).expanduser()
    if guard.is_link(p) or not p.is_dir():raise ValueError('Existing regular results folder required')
    if any(guard.is_link(q) for q in p.parents):raise ValueError('Linked ancestor refused')
    if (p/'.project_run.lock').exists():raise RuntimeError('A project run is active; do not generate a review workbook now')
    return p.resolve()


def read_verified(source):
    source=_folder(source);manifest_path=source/'run_manifest.json'
    if guard.is_link(manifest_path) or not manifest_path.is_file():raise ValueError('Missing regular run manifest')
    data=manifest_path.read_bytes()
    if len(data)>8*1024**2:raise ValueError('Oversized run manifest')
    manifest=json.loads(data.decode('utf-8-sig'))
    if manifest.get('state')!='COMPLETED_WITH_DATA_QUALIFICATIONS':
        raise ValueError('Review requires a completed FULL run; failed/blocked/check-only runs are not accepted')
    if manifest.get('input_output_guard',{}).get('passed') is not True:
        raise ValueError('Source input/output guard did not pass')
    outputs=manifest.get('outputs',{});contents={};signatures={};total=0
    for name in REQUIRED+OPTIONAL:
        if name not in outputs:
            if name in REQUIRED:raise ValueError('Required current-run evidence missing: '+name)
            continue
        f=source/name;sig=outputs[name]
        if guard.is_link(f) or not f.is_file():raise ValueError('Missing/linked review evidence: '+name)
        if f.stat().st_size>MAX_FILE_BYTES:raise ValueError('Review evidence too large: '+name)
        raw=f.read_bytes();total+=len(raw)
        if total>MAX_TOTAL_BYTES:raise ValueError('Review evidence exceeds total memory bound')
        if len(raw)!=sig['bytes'] or hashlib.sha256(raw).hexdigest()!=sig['sha256']:
            raise ValueError('Review evidence checksum mismatch: '+name)
        contents[name]=raw;signatures[name]={'bytes':len(raw),'sha256':sig['sha256']}
    if manifest_path.read_bytes()!=data:raise RuntimeError('Source manifest changed during review read')
    return manifest,contents,signatures,hashlib.sha256(data).hexdigest()


def _rows(raw):
    reader=csv.DictReader(io.StringIO(raw.decode('utf-8-sig')))
    if not reader.fieldnames or len(reader.fieldnames)!=len(set(reader.fieldnames)):
        raise ValueError('Missing/duplicate CSV headers')
    rows=list(reader)
    if any(None in r or any(v is None for v in r.values()) for r in rows):raise ValueError('Malformed review CSV row')
    return reader.fieldnames, rows


def _integer(token):
    value=str(token).strip()
    if not value or not value.lstrip('-').isdigit():raise ValueError('Exact integer ID required')
    number=int(value)
    if not -(2**63)<=number<2**63:raise ValueError('ID outside signed int64')
    return str(number)


def dataset(manifest,contents,manifest_sha):
    vertices={_integer(r['vertex_id']):r for r in _rows(contents['vertices_enriched.csv'])[1]}
    raw=json.loads(contents['raw_geometry_snapshot.json'].decode('utf-8-sig'))
    mappings={}; alternatives={}; quality={r['node_id']:r for r in _rows(contents['mapping_qa_effective.csv'])[1]}
    for r in _rows(contents['mapping_effective.csv'])[1]:
        mappings.setdefault(r['node_id'],[]).append(_integer(r['structural_vertex_id']))
    for r in _rows(contents.get('mapping_alternative_candidates.csv',b'node_id,structural_vertex_id\n'))[1]:
        alternatives.setdefault(r['node_id'],[]).append(_integer(r['structural_vertex_id']))
    support={r['node_id']:r for r in _rows(contents.get('mapping_spatial_reaudit.csv',b'node_id\n'))[1]}
    losses={}
    for r in _rows(contents.get('topology_single_edge_priority.csv',b'src_id,dst_id,lost_reachable_single_edge\n'))[1]:
        pair=(_integer(r['src_id']),_integer(r['dst_id']))
        loss=int(r['lost_reachable_single_edge'])
        losses[pair]=max(losses.get(pair,0),loss)
    cards=[];geometry={};schemas={};seen=set()
    def include(vid):
        vid=_integer(vid)
        if vid not in vertices:raise ValueError('Review references unknown vertex '+vid)
        if vid not in geometry:
            r=vertices[vid];line=wkt.loads(r['geometry_wkt'])
            if line.geom_type!='LineString' or line.is_empty:raise ValueError('Expected full LineString evidence')
            coordinates=[list(x) for x in line.coords]
            if any(len(x)!=2 or not all(math.isfinite(v) for v in x) for x in coordinates):raise ValueError('Invalid geometry')
            geometry[vid]={'coordinates':coordinates,'name':r.get('road_name',r.get('name','')),
                           'oneway':r.get('oneway','NOT_IN_THIS_OUTPUT'), 'layer':r.get('layer','NOT_IN_THIS_OUTPUT')}
        return vid
    for mode,(filename,export_name) in MODES.items():
        columns,rows=_rows(contents[filename]);schemas[mode]={'columns':columns,'filename':export_name}
        for r in rows:
            if mode=='topology':
                a,b=_integer(r['src_id']),_integer(r['dst_id']);item=a+' -> '+b
                ids=[include(a),include(b)];coords=[];priority=losses.get((a,b),0)
                details={'single_edge_max_reachability_loss':priority,'source_assertions':r,
                         'warning':'Reachability loss does not prove an edge wrong. KEEP/REMOVE needs external evidence.'}
                status='REQUIRES_REVIEW'
            else:
                item=r['node_id'];priority=0
                ids=[include(v) for v in dict.fromkeys(mappings.get(item,[])+alternatives.get(item,[]))]
                coords=raw.get(item,{}).get('coordinates',[])
                if not isinstance(coords,list) or any(not isinstance(x,list) or len(x)!=2 or
                    any(isinstance(v,bool) or not isinstance(v,(int,float)) or not math.isfinite(v) for v in x) for x in coords):
                    raise ValueError('Invalid raw geometry evidence')
                status=quality.get(item,{}).get('mapping_status','MISSING_QA')
                details={'qa':quality.get(item,{}),'spatial_reaudit':support.get(item,{}),
                         'current_vertex_ids':mappings.get(item,[]),'alternative_vertex_ids':alternatives.get(item,[]),
                         'warning':'Alternative IDs are suggestions, not approved replacements; full geometry QA is rerun.'}
            key=mode+':'+item
            if key in seen:raise ValueError('Duplicate review item '+key)
            seen.add(key)
            # A new workbook starts undecided. Never carry review assertions from a template.
            original=dict(r)
            for field in MUTABLE-{'proposed_vertex_ids'}:
                if field in original:original[field]=''
            cards.append({'key':key,'kind':mode,'id':item,'status':status,'priority':priority,
                          'vertices':ids,'raw_coordinates':coords,'details':details,'original':original})
    cards.sort(key=lambda c:(c['kind'], -c['priority'], c['status']!='REVIEW',c['id']))
    return {'run_id':manifest['run_id'],'source_manifest_sha256':manifest_sha,
            'cards':cards,'geometries':geometry,'schemas':schemas,
            'automatic_decisions':0,'network_requests':0}


def build(source,output):
    source=_folder(source);output=_folder(output)
    if any(guard.is_link(p) or not p.is_file() for p in output.iterdir()):raise ValueError('Output results/ must be flat')
    if source!=output and (output.name!='results'):raise ValueError('Publish only into the supplied results/ folder')
    manifest,contents,signatures,sha=read_verified(source)
    payload=dataset(manifest,contents,sha)
    text=json.dumps(payload,ensure_ascii=False,allow_nan=False).replace('<','\\u003c').replace('>','\\u003e').replace('&','\\u0026')
    page=HTML.replace('__DATA__',text)
    f=pa.outpath(output,'review_workbench.html');tmp=f.with_suffix('.html.tmp')
    try:tmp.write_text(page,encoding='utf-8');tmp.replace(f)
    finally:tmp.unlink(missing_ok=True)
    info={'version':'R13-review-workbench','source_run_id':manifest['run_id'],'source_manifest_sha256':sha,
          'verified_inputs':signatures,'cards':len(payload['cards']),
          'cards_by_kind':{k:sum(c['kind']==k for c in payload['cards']) for k in MODES},
          'output':{'path':f.name,'bytes':f.stat().st_size,'sha256':pa.digest(f)},
          'automatic_approvals':0,'input_files_modified':False,'network_requests':0,
          'interpretation':'Review aid only. Reviewer evidence is not independently verified; Python validators remain mandatory.'}
    pa.write_json(output,'review_workbench_manifest.json',info)
    return info

HTML=r'''<!doctype html><html lang="vi"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src data:; connect-src 'none'">
<title>R13 | Rà soát có chứng cứ</title><style>
body{font:16px system-ui;max-width:1300px;margin:24px auto;padding:0 20px}label{display:inline-block;margin:8px}select,input,textarea,button{font:inherit;padding:8px;max-width:100%;box-sizing:border-box}button{cursor:pointer;margin:5px}textarea{width:100%;height:90px}svg{width:100%;height:410px;border:1px solid #777}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:13px}.note{border:1px solid #888;padding:14px}#message{font-weight:bold}fieldset{margin:16px 0}#reviewer{width:240px}#ids{width:100%}#item{max-width:95%}
</style></head><body><h1>R13 — Rà soát mapping và kết nối</h1>
<p class="note">Chỉ dùng dữ liệu của một lượt chạy đã kiểm tra checksum. Hình học không phải bằng chứng luật rẽ hay chiều xe. Không có phê duyệt tự động. Ghi nguồn chứng cứ ngoài dữ liệu này trước khi quyết định. Mọi quyết định đang lưu trong phiên trang; xuất bản nháp để tránh mất khi đóng trang.</p>
<p id="identity"></p><label>Nhóm <select id="kind"><option value="approval">Duyệt/bác mapping hiện tại</option><option value="replacement">Đề xuất thay mapping</option><option value="topology">Giữ/bỏ cạnh có cảnh báo</option></select></label>
<label>Lọc <input id="query" placeholder="node_0084, REVIEW, 3626..."></label><select id="item"></select>
<p>Nét đứt: TomTom. Nét liền: OSM, gồm mapping hiện tại và ứng viên. Chấm đầu polyline <b>không chứng nhận hướng xe</b>. Cạnh được sắp theo tác động mất khả năng tới được, không phải xác suất sai.</p>
<svg id="canvas" viewBox="0 0 1000 410" role="img" aria-label="Đối chiếu hình học"></svg>
<fieldset><legend>Quyết định của người rà soát</legend><label>Quyết định <select id="action"></select></label><label>Người rà soát <input id="reviewer"></label>
<div id="idsbox"><label for="ids">Các vertex ID đề xuất, cách nhau bằng dấu ; (chỉ thay sau khi kiểm tra)</label><input id="ids"></div>
<label><input type="checkbox" id="direction">Đã xác minh hướng bằng chứng cứ</label><label><input type="checkbox" id="segment">Đã xác minh cùng đoạn đường</label><label><input type="checkbox" id="junction">Đã xác minh kết nối nút giao</label>
<label for="evidence">Chứng cứ: tài liệu/ảnh/bản đồ, mốc thời gian, vị trí và lý do quyết định</label><textarea id="evidence"></textarea>
<button id="save">Ghi quyết định cho mục này</button><button id="remove">Bỏ quyết định của mục này</button><p id="message" role="status"></p></fieldset>
<p>Chỉnh sửa mapping/cạnh làm thay hash. Áp dụng sửa rồi chạy lại trước khi lập hồ sơ duyệt mapping mới. Đừng ghép các mẫu duyệt của hai snapshot.</p>
<button id="export">Xuất CSV quyết định của nhóm đang chọn</button><button id="draft">Xuất bản nháp JSON</button><label>Nhập bản nháp cùng snapshot <input type="file" id="import" accept=".json"></label>
<p>CSV xuất ra phải được đặt ở thư mục project (cạnh config.json), <b>không trong data/ hoặc results/</b>, rồi khai báo đường dẫn review trong notebook/config. Công cụ không tự áp dụng quyết định.</p>
<details><summary>Chi tiết mục đang xem</summary><pre id="detail"></pre></details>
<script type="application/json" id="dataset">__DATA__</script><script>
'use strict';const D=JSON.parse(document.getElementById('dataset').textContent),$=id=>document.getElementById(id),NS='http://www.w3.org/2000/svg';let choices=[],decisions={};
const mutable=new Set(['decision','action','direction_verified','segment_identity_verified','junction_connectivity_verified','reviewer','reviewed_at','evidence','proposed_vertex_ids']);
$('identity').textContent='Run '+D.run_id+' | '+D.cards.length+' mục | manifest SHA-256 '+D.source_manifest_sha256;
function current(){return choices[Number($('item').value)];}
function msg(t){$('message').textContent=t;}
function svg(tag,attrs,text){const e=document.createElementNS(NS,tag);for(const[k,v]of Object.entries(attrs))e.setAttribute(k,String(v));if(text!==undefined)e.textContent=text;$('canvas').appendChild(e);return e;}
function draw(c){$('canvas').replaceChildren();const paths=c.vertices.map(v=>({id:v,xy:D.geometries[v].coordinates,raw:false}));if(c.raw_coordinates.length)paths.push({id:'TomTom',xy:c.raw_coordinates,raw:true});let xmin=Infinity,xmax=-Infinity,ymin=Infinity,ymax=-Infinity,lat=0,n=0;
for(const p of paths)for(const q of p.xy){lat+=q[1];n++;}if(!n){svg('text',{x:20,y:30},'Chưa có hình học.');return;}const cos=Math.cos(lat/n*Math.PI/180);for(const p of paths)for(const q of p.xy){xmin=Math.min(xmin,q[0]*cos);xmax=Math.max(xmax,q[0]*cos);ymin=Math.min(ymin,q[1]);ymax=Math.max(ymax,q[1]);}
const scale=Math.min(880/Math.max(xmax-xmin,1e-9),330/Math.max(ymax-ymin,1e-9));const point=q=>[60+(q[0]*cos-xmin)*scale,370-(q[1]-ymin)*scale];
paths.forEach((p,i)=>{const xy=p.xy.map(point);if(!xy.length)return;const e=svg('polyline',{points:xy.map(q=>q.join(',')).join(' '),fill:'none',stroke:p.raw?'#bb4a00':`hsl(${(i*67+210)%360},65%,35%)`,'stroke-width':p.raw?4:2,'stroke-dasharray':p.raw?'8 6':'none'});const title=document.createElementNS(NS,'title');title.textContent=p.id+(p.raw?'':' — '+D.geometries[p.id].name+' — oneway='+D.geometries[p.id].oneway);e.appendChild(title);svg('circle',{cx:xy[0][0],cy:xy[0][1],r:3});const m=xy[Math.floor(xy.length/2)];svg('text',{x:m[0]+3,y:m[1]-3,'font-size':12},p.id);});}
function select(){const c=current();if(!c){$('canvas').replaceChildren();$('detail').textContent='Không có mục phù hợp.';return;}const options=c.kind==='approval'?['PENDING','APPROVED','REJECTED']:c.kind==='replacement'?['PENDING','REPLACE']:['PENDING','KEEP','REMOVE'];$('action').replaceChildren(...options.map(v=>new Option(v,v)));const saved=decisions[c.key]||{};$('action').value=saved.decision||saved.action||'PENDING';$('reviewer').value=saved.reviewer||'';$('evidence').value=saved.evidence||'';$('ids').value=saved.proposed_vertex_ids||c.original.proposed_vertex_ids||'';for(const[id,f]of [['direction','direction_verified'],['segment','segment_identity_verified'],['junction','junction_connectivity_verified']])$(id).checked=saved[f]==='true';$('idsbox').hidden=c.kind!=='replacement';$('detail').textContent=JSON.stringify(c.details,null,2);msg('Đã ghi '+Object.keys(decisions).length+' quyết định.');draw(c);}
function fill(){const q=$('query').value.toLowerCase();choices=D.cards.filter(c=>c.kind===$('kind').value&&(c.id+' '+c.status).toLowerCase().includes(q));$('item').replaceChildren(...choices.map((c,i)=>new Option(c.id+' | '+c.status+(c.kind==='topology'?' | mất tối đa '+c.priority+' đỉnh':''),String(i))));select();}
function validate(c,r){const action=r.decision||r.action;const allowed=c.kind==='approval'?['APPROVED','REJECTED']:c.kind==='replacement'?['REPLACE']:['KEEP','REMOVE'];if(!allowed.includes(action))throw Error('Chọn một quyết định, không để PENDING.');for(const f of ['reviewer','evidence','reviewed_at'])if(typeof r[f]!=='string'||!r[f].trim())throw Error('Thiếu '+f);if(!/T.*(?:Z|[+-]\d\d:\d\d)$/.test(r.reviewed_at)||Number.isNaN(Date.parse(r.reviewed_at)))throw Error('Thời điểm phải có múi giờ.');if(['APPROVED','REPLACE'].includes(action)&&(r.direction_verified!=='true'||r.segment_identity_verified!=='true'))throw Error('Cần xác minh hướng và cùng đoạn đường.');if(action==='REPLACE'){const ids=r.proposed_vertex_ids.split(';').map(x=>x.trim());if(!ids.length||ids.some(x=>!/^[-]?\d+$/.test(x))||new Set(ids).size!==ids.length)throw Error('ID phải là số nguyên duy nhất, phân cách bằng ;');}for(const f of Object.keys(r))if(!mutable.has(f))throw Error('Không được sửa trường binding: '+f);}
$('save').onclick=()=>{try{const c=current();if(!c)throw Error('Chọn một mục.');const r={reviewer:$('reviewer').value.trim(),evidence:$('evidence').value.trim(),reviewed_at:new Date().toISOString(),direction_verified:String($('direction').checked)};if(c.kind==='topology')r.junction_connectivity_verified=String($('junction').checked);else r.segment_identity_verified=String($('segment').checked);r[c.kind==='approval'?'decision':'action']=$('action').value;if(c.kind==='replacement')r.proposed_vertex_ids=$('ids').value.trim();validate(c,r);decisions[c.key]=r;msg('Đã ghi '+c.id+'. Xuất CSV hoặc bản nháp trước khi đóng trang.');}catch(e){msg(e.message);}};
$('remove').onclick=()=>{const c=current();if(c){delete decisions[c.key];select();}};
function download(name,text,type){const blob=new Blob([text],{type}),url=URL.createObjectURL(blob),a=document.createElement('a');a.href=url;a.download=name;document.body.appendChild(a);a.click();a.remove();setTimeout(()=>URL.revokeObjectURL(url),1000);}
function csvValue(x){return '"'+String(x??'').replaceAll('"','""')+'"';}
$('export').onclick=()=>{try{const mode=$('kind').value,s=D.schemas[mode],rows=D.cards.filter(c=>c.kind===mode&&decisions[c.key]).map(c=>{validate(c,decisions[c.key]);return {...c.original,...decisions[c.key]};});if(!rows.length)throw Error('Chưa có quyết định trong nhóm.');const text='\ufeff'+[s.columns,...rows.map(r=>s.columns.map(k=>r[k]??''))].map(r=>r.map(csvValue).join(',')).join('\r\n')+'\r\n';download(s.filename,text,'text/csv;charset=utf-8');msg('Đã xuất '+rows.length+' quyết định. Python sẽ kiểm tra hash và hình học khi áp dụng.');}catch(e){msg(e.message);}};
$('draft').onclick=()=>download('review_draft_'+D.run_id+'.json',JSON.stringify({version:'R13-review-draft',source_manifest_sha256:D.source_manifest_sha256,decisions},null,2),'application/json');
$('import').onchange=async e=>{try{const file=e.target.files[0];if(!file)return;if(file.size>8*1024*1024)throw Error('Bản nháp quá lớn.');const d=JSON.parse(await file.text());if(d.version!=='R13-review-draft'||d.source_manifest_sha256!==D.source_manifest_sha256||!d.decisions||Array.isArray(d.decisions))throw Error('Bản nháp không thuộc snapshot này.');const next={};for(const[key,r]of Object.entries(d.decisions)){const c=D.cards.find(c=>c.key===key);if(!c)throw Error('Mục không tồn tại.');validate(c,r);next[key]=r;}decisions=next;select();}catch(err){msg(err.message);}};
$('kind').onchange=fill;$('query').oninput=fill;$('item').onchange=select;fill();
</script></body></html>'''

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--source',required=True,help='Existing completed results folder (read only)')
    p.add_argument('--output',default=str(Path(__file__).resolve().parent/'results'))
    args=p.parse_args()
    print(json.dumps(build(args.source,args.output),ensure_ascii=False,indent=2))
