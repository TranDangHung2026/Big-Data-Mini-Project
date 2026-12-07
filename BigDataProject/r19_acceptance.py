"""R19: descriptive reportability is not a relaxed numerical or timing PASS.

CV 15% remains the inherited precision flag. All observations remain visible.
A declared descriptive study may report complete, technically valid measurements
with that flag; it may not claim precise comparisons or stable latency from them.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import math
import itertools
import numpy as np
import pandas as pd
from scipy.stats import t as student_t

HARD_FLAGS = ('measurement_plan_complete', 'process_completed', 'runtime_complete',
              'telemetry_complete', 'environment_qualified', 'numerical_checks_passed')
ZERO_FIELDS = ('rows_removed', 'automatic_retries', 'monitor_gap_count', 'monitor_error_count')
GROUPS = ['case_id', 'algorithm']


def assess_attempt(attempt, *, identity_verified=False):
    """Fail closed on unknown/missing evidence. Never infer PASS from absence."""
    gate = attempt.get('benchmark_measurement_gate', {})
    reasons = []
    if identity_verified is not True:
        reasons.append('MODEL_SOURCE_PROTOCOL_IDENTITY_NOT_VERIFIED')
    if attempt.get('state') != 'BENCHMARK_ONLY_COMPLETED':
        reasons.append('PROCESS_NOT_COMPLETED')
    if attempt.get('input_output_guard', {}).get('passed') is not True:
        reasons.append('INPUT_OUTPUT_GUARD_NOT_PASSED')
    reasons += [key.upper() + '_NOT_TRUE' for key in HARD_FLAGS if gate.get(key) is not True]
    reasons += [key.upper() + '_NOT_ZERO' for key in ZERO_FIELDS
                if type(gate.get(key)) is not int or gate[key] != 0]
    n, planned = gate.get('measurements_retained'), gate.get('planned_measurements')
    if type(n) is not int or type(planned) is not int or n <= 0 or n != planned:
        reasons.append('MEASUREMENT_COUNT_NOT_COMPLETE')
    status = gate.get('status')
    if status not in {'QUALIFIED_LOCAL_TIMING', 'UNQUALIFIED_TIMING'}:
        reasons.append('UNSUPPORTED_GATE_STATUS')
    precision = gate.get('timing_precision_qualified')
    if type(precision) is not bool:
        reasons.append('PRECISION_STATUS_UNKNOWN')
    if (status == 'QUALIFIED_LOCAL_TIMING' and
            (precision is not True or gate.get('performance_claim_ready') is not True)):
        reasons.append('STRICT_GATE_CONTRADICTION')
    if (status == 'UNQUALIFIED_TIMING' and
            (precision is not False or gate.get('performance_claim_ready') is not False)):
        reasons.append('WARNING_GATE_CONTRADICTION')
    hard = not reasons
    return {'technical_validity_passed': hard,
            'descriptive_reportable': hard,
            'strict_timing_precision_passed': hard and precision is True,
            'status': ('NOT_REPORTABLE_AS_VALID_TIMING' if not hard else
                       'DESCRIPTIVE_VALID_PRECISE' if precision else
                       'DESCRIPTIVE_VALID_WITH_PRECISION_WARNINGS'),
            'hard_failures': reasons, 'original_measurement_status': status,
            'original_performance_claim_ready': gate.get('performance_claim_ready'),
            'original_evidence_reclassified': False, 'outliers_removed': 0,
            'interpretation': 'Descriptive local timing only; warnings remain. '
                              'No citywide, causal, cluster-speedup or guaranteed-latency claim.'}


def _numeric(frame, name, *, integer=False, minimum=None):
    if name not in frame:
        raise ValueError('Missing measurement column: ' + name)
    # Booleans are not integer measurements, even when float(True)==1.
    if frame[name].map(lambda x: isinstance(x, (bool, np.bool_))).any():
        raise ValueError('Boolean in numeric measurement: ' + name)
    value = pd.to_numeric(frame[name], errors='raise').to_numpy(float)
    if not np.isfinite(value).all() or (integer and np.any(value != np.floor(value))):
        raise ValueError('Nonfinite/noninteger measurement: ' + name)
    if minimum is not None and np.any(value < minimum):
        raise ValueError('Measurement below bound: ' + name)
    return value.astype(np.int64) if integer else value


def validate_measurements(frame, protocol, cfg):
    """Validate the full case x algorithm x JVM x round grid, not just row count."""
    f = frame.copy()
    if f.empty or not {'case_id', 'algorithm'}.issubset(f):
        raise ValueError('Nonempty measurement table required')
    for key in ('planned_forks', 'rounds_per_fork', 'unique_cases', 'planned_measurements'):
        if type(protocol.get(key)) is not int or protocol[key] < 1:
            raise ValueError('Missing/invalid declared protocol: ' + key)
    forks, rounds = protocol['planned_forks'], protocol['rounds_per_fork']
    for key in ('fork_id','repeat','vertices','edges','partitions','iterations'):
        f[key] = _numeric(f, key, integer=True, minimum=1)
    f['solver_time_sec'] = _numeric(f, 'solver_time_sec', minimum=0)
    if (f.solver_time_sec <= 0).any():
        raise ValueError('Positive solver times required')
    if (not f.algorithm.isin(['pagerank','ppr']).all() or f.case_id.isna().any()
            or f.case_id.astype(str).str.strip().eq('').any()):
        raise ValueError('Unknown algorithm/empty case')
    if len(f) != protocol['planned_measurements']:
        raise ValueError('Incomplete/extra measurement rows')
    if f.duplicated(['case_id','algorithm','fork_id','repeat']).any():
        raise ValueError('Duplicate measurement coordinate')
    cases = set(f.case_id)
    if len(cases) != protocol['unique_cases']:
        raise ValueError('Wrong number of cases')
    wanted = set(itertools.product(cases, ['pagerank','ppr'], range(1,forks+1), range(1,rounds+1)))
    got = set(f[['case_id','algorithm','fork_id','repeat']].itertuples(index=False,name=None))
    if got != wanted:
        raise ValueError('Incomplete case/algorithm/fork/round grid')
    target = cfg.get('target_l1_error')
    if type(target) not in (int,float) or not math.isfinite(target) or target <= 0:
        raise ValueError('Missing numerical tolerance')
    for key in ('error_bound_l1','residual_l1'):
        f[key] = _numeric(f,key,minimum=0)
    if (f.error_bound_l1 > target).any():
        raise ValueError('Measurement numerical bound exceeds tolerance')
    if 'certified' not in f or not f.certified.astype(str).str.lower().eq('true').all():
        raise ValueError('Uncertified measurement retained; cannot call it valid timing')
    if 'source_id' not in f:
        raise ValueError('Missing measured source identity')
    ppr = pd.to_numeric(f.loc[f.algorithm.eq('ppr'),'source_id'],errors='raise')
    sid = protocol.get('benchmark_ppr_source_id')
    if type(sid) is not int or not ppr.eq(sid).all():
        raise ValueError('Wrong PPR source in measurements')
    pr = f.loc[f.algorithm.eq('pagerank'),'source_id']
    if not (pr.isna() | pr.astype(str).eq('')).all():
        raise ValueError('Global PageRank rows unexpectedly have a source')
    if not f.iterations.eq(protocol.get('iterations_fixed')).all():
        raise ValueError('Different fixed work/iteration count')
    for _, g in f.groupby('case_id',sort=True):
        for key in ('vertices','edges','partitions','iterations'):
            if g[key].nunique(dropna=False) != 1:
                raise ValueError('Case metadata changes across repetitions: ' + key)
    return f


def summarize_measurements(frame, protocol, cfg):
    """All-row descriptive statistics and separate JVM-level conditional intervals.

    t intervals use JVM means, not falsely independent per-round observations.
    They are supplementary and require >=5 JVMs plus exchangeability assumptions;
    no interval is used to reclassify CV or delete a slow value.
    """
    f = validate_measurements(frame, protocol, cfg)
    threshold = cfg.get('timing_cv_warning_pct')
    if type(threshold) not in (int,float) or not math.isfinite(threshold) or threshold <= 0:
        raise ValueError('Positive finite CV threshold required')
    summaries, blocks, diagnostics = [], [], []
    for (case, alg), g in f.groupby(GROUPS,sort=True):
        v = g.solver_time_sec.to_numpy(float)
        mean, median = float(np.mean(v)), float(np.median(v))
        q25,q75 = np.quantile(v,[.25,.75],method='linear')
        sd = float(np.std(v,ddof=1)) if len(v)>1 else 0.0
        cv = 100*sd/mean
        fork_means = []
        for fork, part in g.groupby('fork_id',sort=True):
            x = part.solver_time_sec.to_numpy(float)
            fork_means.append(float(np.mean(x)))
            blocks.append({'case_id':case,'algorithm':alg,'fork_id':int(fork),'rounds':len(x),
                           'mean_sec':float(np.mean(x)),'median_sec':float(np.median(x)),
                           'min_sec':float(min(x)),'max_sec':float(max(x))})
        fm=np.array(fork_means); m=len(fm)
        width = float(student_t.ppf(.975,m-1)*np.std(fm,ddof=1)/np.sqrt(m)) if m>=5 else None
        summary={'case_id':case,'algorithm':alg,'vertices':int(g.vertices.iloc[0]),
                 'edges':int(g.edges.iloc[0]),'partitions':int(g.partitions.iloc[0]),
                 'iterations':int(g.iterations.iloc[0]),'observations':len(v),'jvm_forks':m,
                 'mean_sec':mean,'median_sec':median,'q25_sec':float(q25),'q75_sec':float(q75),
                 'iqr_sec':float(q75-q25),'mad_sec':float(np.median(np.abs(v-median))),
                 'std_sec':sd,'min_sec':float(min(v)),'max_sec':float(max(v)),
                 'cv_pct_all_rows':cv,'cv_threshold_pct':float(threshold),'precision_warning':bool(cv>threshold),
                 'mean_of_fork_means_sec':float(np.mean(fm)),
                 'conditional_fork_mean_t95_low_sec':float(np.mean(fm))-width if width is not None else None,
                 'conditional_fork_mean_t95_high_sec':float(np.mean(fm))+width if width is not None else None,
                 'interval_scope':'conditional_on_exchangeable_JVM_means; small_fork_count; not_distribution_free' if m>=5 else 'not_estimated_fewer_than_5_JVMs',
                 'readiness':'PRECISE_LOCAL_DESCRIPTION' if cv<=threshold else 'DESCRIPTIVE_ONLY_PRECISION_WARNING',
                 'rows_removed':0,'independent_rounds_assumed':False}
        summaries.append(summary)
        for row in g.to_dict('records'):
            # Diagnostics are an overlay, not an exclusion or subtraction rule.
            t=float(row['solver_time_sec']);gc=row.get('gc_time_ms');cpu=row.get('jvm_process_cpu_sec')
            diagnostics.append({'case_id':case,'algorithm':alg,'fork_id':int(row['fork_id']),
                'repeat':int(row['repeat']),'solver_time_sec':t,'relative_to_case_median':t/median,
                'above_1_5x_median':bool(t>1.5*median),'precision_warning_case':bool(cv>threshold),
                'gc_time_ms':gc,'gc_fraction':float(gc)/(1000*t) if gc is not None and pd.notna(gc) else None,
                'jvm_cpu_sec':cpu,'jvm_cpu_to_wall':float(cpu)/t if cpu is not None and pd.notna(cpu) else None,
                'jit_ms':row.get('jvm_compilation_time_ms'),
                'solver_started_epoch_ms':row.get('solver_started_epoch_ms'),
                'solver_finished_epoch_ms':row.get('solver_finished_epoch_ms'),
                'row_retained':True,'causal_explanation_established':False})
    return pd.DataFrame(summaries),pd.DataFrame(blocks),pd.DataFrame(diagnostics)


def check_summary_consistency(recomputed, original):
    """Check the sealed original mean/median/CV, not just the status string."""
    required={'case_id','algorithm','mean_sec','median_sec','cv_pct'}
    if not required.issubset(original) or original.duplicated(GROUPS).any():
        raise ValueError('Invalid inherited summary table')
    left=recomputed.set_index(GROUPS);right=original.set_index(GROUPS)
    if set(left.index)!=set(right.index):raise ValueError('Summary cases do not match raw rows')
    right=right.loc[left.index]
    for new, old in [('mean_sec','mean_sec'),('median_sec','median_sec'),('cv_pct_all_rows','cv_pct')]:
        v=pd.to_numeric(right[old],errors='raise').to_numpy(float)
        if not np.isfinite(v).all() or not np.allclose(left[new],v,rtol=1e-10,atol=1e-12):
            raise ValueError('Summary does not reproduce retained measurements: '+old)
    return True
