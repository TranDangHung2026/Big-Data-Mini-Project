"""R19: verified, source-specific descriptive results with unchanged strict gates.

This reporter never invokes Spark, opens raw data or edits producing manifests.
Historical evidence can be summarized, but cannot become a new formal experiment.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import argparse
import json
from pathlib import Path
import pandas as pd
import project_analysis as pa
import runtime_guard as guard
from r16_bundle import bound_file
from r18_evidence import inventory,readiness,regular_json
from r19_acceptance import assess_attempt,summarize_measurements,check_summary_consistency
from r19_release import VERSION,execution_identity

REPORT_FILES=('r19_final_report.json','r19_final_report.md','r19_timing_summary.csv',
              'r19_jvm_blocks.csv','r19_timing_diagnostics.csv')


def validate_gate_vs_rows(gate,summary):
    count=int(summary.precision_warning.sum())
    declared=gate.get('timing_warning_configurations')
    if type(declared) is not int or declared!=count:
        raise ValueError('Timing warnings do not reproduce all measured rows')
    if gate.get('timing_precision_qualified') is not (count==0):
        raise ValueError('Timing precision flag differs from measurements')
    return count


def formal_binding_report(root,e):
    """Formal completion needs pre-existing protocol + stage ledger, not a label."""
    from r19_formal import read_protocol,load_ledger,stage_artifact
    folder=e['folder'];main=e.get('main') or {};suite=e.get('suite') or {}
    absent={'status':'NOT_A_NEW_R19_FORMAL_CAMPAIGN','verified':False,
            'reason':'No frozen R19 protocol and completed campaign ledger; retrospective reporting only.'}
    if not (folder/'r19_protocol.json').exists():return absent
    protocol,binding=read_protocol(root,verify_current=False)
    ledger=load_ledger(folder,protocol['protocol_id'])
    stages=ledger['stages']
    if any(stages.get(k,{}).get('state')!='COMPLETED' for k in ('analysis','benchmark')):
        return {'status':'FORMAL_CAMPAIGN_INCOMPLETE','verified':False,'protocol_id':protocol['protocol_id'],
                'stages':{k:v.get('state') for k,v in stages.items()},'primary_source':protocol['design']['primary_source_key']}
    if stage_artifact(folder,stages['analysis'])!=main or stage_artifact(folder,stages['benchmark'])!=suite:
        raise ValueError('Current pointers do not match completed formal stage artifacts')
    if main.get('r19_formal_protocol')!=binding or main.get('patch_version')!=VERSION:
        raise ValueError('Main result was not executed under frozen R19 protocol')
    if main.get('r19_execution_identity')!=protocol['execution_identity']:
        raise ValueError('Main executed code does not match frozen release identity')
    wanted=protocol['design']['benchmark_source_keys']
    cases=suite.get('predeclared_cases',[])
    if ([r.get('source_key') for r in cases]!=wanted or any(r.get('process_mode')!='off' for r in cases)
            or suite.get('planned_configuration',{}).get('r19_protocol_binding')!=binding):
        raise ValueError('Suite source/design differs from formal protocol')
    expected={k:v for k,v in protocol['source_binding'].items()
              if k not in {'FORMAL_DESIGN.json','requirements.txt','Project_Introduction.pdf'}}
    if suite.get('code_configuration_binding')!=expected:
        raise ValueError('Suite code/configuration binding differs from frozen code')
    for row in suite.get('attempts',[]):
        a=regular_json(bound_file(folder,row['manifest'],{row['manifest']:row}))
        if a.get('r19_formal_protocol')!=binding or a.get('r19_execution_identity')!=protocol['execution_identity']:
            raise ValueError('A timed attempt was executed with different frozen code')
    return {'status':'FROZEN_R19_CAMPAIGN_BOUND','verified':True,'protocol_id':protocol['protocol_id'],
            'primary_source':protocol['design']['primary_source_key'],'declared_timing_sources':wanted,
            'raw_window':{'start':protocol['design']['raw_start'],'end_exclusive':protocol['design']['raw_end']},
            'source_selection_reason':protocol['design']['source_selection_reason'],
            'no_historical_result_promoted':True}


def analysis_check(main):
    seg=main.get('r16_segment_analysis',{});cert=seg.get('topk_certification',{})
    stats=main.get('r17_segment_traffic',{}).get('statistics_consistency',{})
    stages=main.get('stages',{})
    needed=('input_validation','real_checkpoint_equivalence','real_spark_selftest','rank_and_independent_audit')
    numeric=(main.get('state')=='COMPLETED_WITH_DATA_QUALIFICATIONS'
             and main.get('input_output_guard',{}).get('passed') is True
             and all(stages.get(k)=='PASS' for k in needed)
             and seg.get('status')=='NUMERICALLY_VALIDATED_SEGMENT_EXPERIMENT'
             and type(cert.get('tested_jobs')) is int and cert['tested_jobs']>0
             and cert.get('membership_certified')==cert['tested_jobs']
             and cert.get('boundary_unresolved')==0)
    exploratory=(seg.get('traffic',{}).get('status')=='EXPLORATORY_SECONDARY_ASSOCIATION'
                 and stats.get('status')=='VERIFIED_SAME_COHORT_AND_ARITHMETIC'
                 and type(stats.get('rows')) is int and stats['rows']>=3)
    return {'numerical_segment_objectives_met':numeric,'exploratory_association_available':exploratory,
            'topk_membership_certification':cert,'statistics_consistency':stats.get('status'),
            'paired_traffic_nodes':stats.get('rows'),'road_ground_truth_verified':False,
            'weak_correlation_is_failure':False,'unique_total_order_required':False}


def build_report(root):
    e=inventory(root,include_derived=False);folder=e['folder']
    if e['relations']:raise ValueError('Evidence identity links failed: '+', '.join(e['relations']))
    m=e['main'] or {};suite=e['suite'];latest=e['benchmark'];sources=[];summaries=[];blocks=[];diagnostics=[]
    records=(suite or {}).get('attempts',[])
    # A standalone attempt remains separate and never stands for an entire suite.
    if not suite and latest:
        pointer=regular_json(folder/'benchmark_only_latest.json')
        records=[{**pointer,'source_key':latest.get('benchmark_protocol',{}).get('benchmark_ppr_source_key'),
                  'identity_verified':bool(latest.get('analysis_parent_run_id')==m.get('run_id') and
                   latest.get('graph_model',{}).get('model_id')==m.get('r16_segment_analysis',{}).get('model_id')),
                  'process_mode':latest.get('config',{}).get('r17_process_mode')}]
    for row in records:
        a=regular_json(bound_file(folder,row['manifest'],{row['manifest']:row}))
        status=assess_attempt(a,identity_verified=row.get('identity_verified') is True)
        source={'source_key':row.get('source_key'),'run_id':a.get('run_id'),
                'manifest':row['manifest'],'model_id':a.get('graph_model',{}).get('model_id'),
                'execution_release':a.get('patch_version'),'execution_identity':a.get('r19_execution_identity'),
                'original_gate':a.get('benchmark_measurement_gate',{}),**status}
        if status['technical_validity_passed']:
            logical=a.get('logical_files',{});outputs=a['outputs']
            raw=bound_file(folder,logical['benchmark_runs.csv'],outputs)
            orig=bound_file(folder,logical['benchmark_summary.csv'],outputs)
            f=pd.read_csv(raw,float_precision='round_trip');old=pd.read_csv(orig,float_precision='round_trip')
            sm,bl,di=summarize_measurements(f,a['benchmark_protocol'],a['config'])
            check_summary_consistency(sm,old)
            source['precision_warning_configurations']=validate_gate_vs_rows(a['benchmark_measurement_gate'],sm)
            source['measurements_recomputed']=len(f);source['configurations_recomputed']=len(sm)
            for frame,target in ((sm,summaries),(bl,blocks),(di,diagnostics)):
                frame.insert(0,'source_key',row.get('source_key'));frame.insert(1,'attempt_run_id',a['run_id'])
                frame.insert(2,'diagnostics_mode',row.get('process_mode','off'));target.append(frame)
        sources.append(source)
    planned=len((suite or {}).get('predeclared_cases',[])) if suite else (1 if latest else 0)
    complete=(suite or {}).get('collection_complete',False) if suite else bool(latest and latest.get('state')=='BENCHMARK_ONLY_COMPLETED')
    all_valid=bool(complete and planned>0 and len(sources)==planned and all(x['technical_validity_passed'] for x in sources))
    formal=formal_binding_report(root,e);main_check=analysis_check(m)
    course_ready=(formal['verified'] and all_valid and main_check['numerical_segment_objectives_met']
                  and main_check['exploratory_association_available'])
    original=readiness(e)
    report={'version':VERSION,'reporting_software':execution_identity(root),'analysis_run_id':m.get('run_id'),
            'analysis_execution_release':m.get('patch_version'),'model_id':original['model_id'],
            'formal_protocol':formal,'analysis':main_check,
            'timing':{'scope':'ENTIRE_DECLARED_SUITE' if suite else 'STANDALONE_ATTEMPT_ONLY',
                      'suite_id':(suite or {}).get('suite_id'),'collection_complete':complete,'planned_sources':planned,
                      'collected_sources':len(sources),'technically_valid_sources':sum(x['technical_validity_passed'] for x in sources),
                      'strict_precise_sources':sum(x['strict_timing_precision_passed'] for x in sources),
                      'descriptive_reportable':all_valid,'strict_all_precise':bool(all_valid and all(x['strict_timing_precision_passed'] for x in sources)),
                      'sources':sources,'attempts_pooled':False,'rows_removed':0,'automatic_retries':0},
            'latest_attempt_is_not_suite_verdict':original['benchmark'],
            'completion':{'status':'READY_FOR_DECLARED_DESCRIPTIVE_COURSE_REPORT_WITH_LIMITATIONS' if course_ready else 'NOT_ESTABLISHED_FOR_NEW_FORMAL_COURSE_RUN',
                          'ready_for_declared_scope':course_ready,'guaranteed_grade_or_acceptance':False,
                          'ready_for_unqualified_real_road_claims':False},
            'domain_review':original['review'],'raw_window':original['raw_window'],
            'limitations':['Road graph is a recorded directed-segment hypothesis, not a legal navigation certification.',
                           'Mapping/human direction review remains pending unless explicitly supported by evidence.',
                           'CV>15% rows remain precision warnings; no precise latency or speedup claim from these cases.',
                           'Supplementary t intervals assume exchangeable JVM means; few JVMs limit reliability.',
                           'Traffic associations describe the observed paired cohort only; no causality or citywide inference.',
                           'A retrospective R18 reanalysis is not an R19 formal run.'],
            'input_artifacts':e['files'],'input_artifacts_excluded_from_export':e['excluded'],
            'original_manifests_modified':False,'historical_strict_verdicts_changed':False}
    def join(frames):return pd.concat(frames,ignore_index=True) if frames else pd.DataFrame(columns=['source_key','attempt_run_id','case_id','algorithm'])
    return report,join(summaries),join(blocks),join(diagnostics)


def write_report(root):
    root=Path(root).resolve();r,summary,blocks,diagnostics=build_report(root);folder=root/'results'
    if any((folder/x).exists() for x in ('.project_run.lock','.r17_suite.lock','.r19_formal.lock')):
        raise RuntimeError('Wait until all stages stop before reporting')
    pa.write_json(folder,REPORT_FILES[0],r)
    for name,frame in zip(REPORT_FILES[2:],(summary,blocks,diagnostics)):pa.write_csv(folder,name,frame)
    timing=r['timing'];analysis=r['analysis']
    lines=['# R19 — Báo cáo đúng phạm vi và giới hạn',
           f"**Trạng thái phạm vi đã khai báo:** {r['completion']['status']}",
           f"Phiên bản PHÂN TÍCH: {r['analysis_execution_release']}; phiên bản CÔNG CỤ BÁO CÁO: {VERSION}.",
           f"Lượt phân tích: `{r['analysis_run_id']}`. Mô hình: `{r['model_id']}`.",
           f"Khóa giao thức chính thức: {r['formal_protocol']['status']}.",
           '## 1. Mục tiêu tính toán và giao thông',
           f"Số học segment: {analysis['numerical_segment_objectives_met']}; thống kê: {analysis['statistics_consistency']}; mẫu ghép: {analysis['paired_traffic_nodes']} node.",
           'Chứng nhận tập Top-k khác chứng nhận thứ tự. Đồng hạng không phải lỗi cần ép thứ tự.',
           '## 2. Hiệu năng — KHÔNG lấy attempt cuối đại diện cả suite',
           f"Phạm vi: {timing['scope']}; thu thập {timing['collected_sources']}/{timing['planned_sources']} nguồn; hợp lệ kỹ thuật: {timing['technically_valid_sources']}; đạt toàn bộ CV: {timing['strict_precise_sources']}.",
           f"Đủ dữ liệu mô tả: {timing['descriptive_reportable']}; tất cả CV đạt: {timing['strict_all_precise']}.",
           '| Nguồn | Mã lượt | Trạng thái cũ giữ nguyên | Trạng thái mô tả | Cấu hình CV cảnh báo |',
           '|---|---|---|---|---|']
    for x in timing['sources']:
        lines.append(f"| {x['source_key']} | {x['run_id']} | {x['original_measurement_status']} | {x['status']} | {x.get('precision_warning_configurations','Chưa tính')} |")
    lines+=['','Toàn bộ số đo, kể cả số đo chậm, được giữ lại. Báo cáo median/IQR/MAD và mean/SD/CV đồng thời; không dùng chỉ số vững thay CV để đổi PASS.',
            'Khoảng t bổ sung dùng trung bình mỗi JVM (chỉ khi >=5 JVM), không coi các vòng trong một JVM là mẫu độc lập. Khoảng này có giả định trao đổi được giữa JVM, không dùng để nghiệm thu.',
            '## 3. Giới hạn mô hình/dữ liệu',
            f"Rà soát: {r['domain_review']}",f"Cửa sổ dữ liệu (không phải ngày chạy): {r['raw_window']}",
            'Không tự phê duyệt mapping/rẽ, không kết luận nhân quả hoặc đại diện toàn TP.HCM. Tương quan yếu là kết quả khám phá hợp lệ.',
            '## 4. Quy tắc kết thúc cải tiến',
            'Có thể chốt tính năng cho nghiên cứu mô tả đúng phạm vi khi kiểm thử và luồng native trên máy đích đạt, kế hoạch đo đầy đủ và các kiểm tra cứng đạt. Không chạy lại chỉ để CV chuyển xanh. Chỉ mở lại mã khi phát hiện lỗi ảnh hưởng tính đúng/tái lập.',
            'Không bảo đảm điểm số hoặc thay thế quyết định của giảng viên hướng dẫn.',
            'Tệp chi tiết: r19_timing_summary.csv; r19_jvm_blocks.csv; r19_timing_diagnostics.csv.']
    pa.outpath(folder,REPORT_FILES[1]).write_text('\n\n'.join(lines)+'\n',encoding='utf-8')
    sig={n:{'bytes':(folder/n).stat().st_size,'sha256':pa.digest(folder/n)} for n in REPORT_FILES}
    pa.write_json(folder,'r19_report_manifest.json',{'version':VERSION,'analysis_run_id':r['analysis_run_id'],
                  'suite_id':timing['suite_id'],'inputs':r['input_artifacts'],'outputs':sig,
                  'formal_artifacts':{n:{'bytes':(folder/n).stat().st_size,'sha256':pa.digest(folder/n)} for n in
                                      ('r19_protocol.json','r19_protocol.sha256','r19_campaign_state.json') if (folder/n).is_file()},
                  'scope':'Derived read-only report; original manifests and strict verdicts unchanged'})
    return r


def main(argv=None):
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--project',default=str(Path(__file__).resolve().parent))
    args=p.parse_args(argv);r=write_report(args.project)
    print(json.dumps({'report':'results/r19_final_report.md','formal_protocol':r['formal_protocol'],
                      'completion':r['completion'],'timing':{k:v for k,v in r['timing'].items() if k!='sources'}},ensure_ascii=False,indent=2))
    return 0


if __name__=='__main__':raise SystemExit(main())
