"""R12 exact one-edge-at-a-time reachability sensitivity for human review.
Never repairs graph/mapping or claims a flagged edge is physically wrong.
Joint removals and marginal removals answer different counterfactual questions.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
from pathlib import Path
import time
import numpy as np
import pandas as pd
from scipy.sparse.csgraph import breadth_first_order
import project_analysis as pa


def edge_priorities(snapshot, flagged, sources, folder, *, max_candidates=1000):
    if type(max_candidates) is not int or max_candidates<1:raise ValueError('Invalid candidate limit')
    sources=list(sources)
    if not sources or len(set(sources))!=len(sources) or any(s not in snapshot.index for s in sources):
        raise ValueError('Valid distinct graph sources required')
    if not {'src_id','dst_id'}.issubset(flagged):raise ValueError('Missing edge IDs')
    f=flagged.copy()
    for col in ['src_id','dst_id']:f[col]=pa.integer_column(f,col)
    if f.duplicated(['src_id','dst_id']).any():raise ValueError('Duplicate review edge')
    if len(f)>max_candidates:raise ValueError('Review exceeds explicit candidate limit; not silently sampled')
    real=set(zip(snapshot.edges.src_id.astype(int),snapshot.edges.dst_id.astype(int)))
    if any((int(a),int(b)) not in real for a,b in zip(f.src_id,f.dst_id)):
        raise ValueError('Review edge is not in the bound graph')
    started=time.perf_counter()
    base=snapshot.adj.tocsr(copy=True);base.sort_indices()
    masks={}
    for s in sources:
        reached=breadth_first_order(base,snapshot.index[s],directed=True,return_predecessors=False)
        mask=np.zeros(len(snapshot.ids),dtype=bool);mask[reached]=True;masks[s]=mask
    rows=[]
    for r in f.sort_values(['src_id','dst_id']).to_dict('records'):
        a,b=int(r['src_id']),int(r['dst_id']);ia,ib=snapshot.index[a],snapshot.index[b]
        # Zero entries remain traversable in some sparse graph APIs: eliminate them.
        candidate=base.copy();lo,hi=candidate.indptr[ia:ia+2]
        offset=lo+int(np.searchsorted(candidate.indices[lo:hi],ib))
        if offset>=hi or candidate.indices[offset]!=ib:raise RuntimeError('CSR/edge table mismatch')
        candidate.data[offset]=0;candidate.eliminate_zeros()
        for s in sources:
            count=int(masks[s].sum())
            if ia==ib or not masks[s][ia]: lost=0
            else:
                reached=breadth_first_order(candidate,snapshot.index[s],directed=True,return_predecessors=False)
                after=np.zeros(len(snapshot.ids),dtype=bool);after[reached]=True
                if (after & ~masks[s]).any():raise RuntimeError('Deleting an edge increased reachability')
                lost=int((masks[s]&~after).sum())
            rows.append(dict(src_id=a,dst_id=b,source_id=s,baseline_reachable=count,
                lost_reachable_single_edge=lost,lost_reachable_pct=100*lost/count,
                review_flags=str(r.get('flags','')),ground_truth_verified=False,
                scenario='remove_only_this_edge; other_flagged_edges_retained'))
    columns=['src_id','dst_id','source_id','baseline_reachable','lost_reachable_single_edge',
             'lost_reachable_pct','review_flags','ground_truth_verified','scenario']
    table=pd.DataFrame(rows,columns=columns)
    if len(table):table=table.sort_values(['lost_reachable_single_edge','src_id','dst_id','source_id'],ascending=[False,True,True,True])
    pa.write_csv(folder,'topology_single_edge_priority.csv',table)
    report={'status':'COMPLETED_COUNTERFACTUAL_REVIEW_PRIORITY','candidate_edges':len(f),
            'sources':sources,'evaluated_edge_source_pairs':len(table),
            'edges_with_single_edge_reachability_loss':int(len(table.loc[table.lost_reachable_single_edge.gt(0),['src_id','dst_id']].drop_duplicates())) if len(table) else 0,
            'maximum_single_edge_loss':int(table.lost_reachable_single_edge.max()) if len(table) else 0,
            'vertices_sha256':pa.digest(snapshot.vfile),'edges_sha256':pa.digest(snapshot.efile),
            'elapsed_seconds':time.perf_counter()-started,'graph_edits_applied':0,
            'qualification':'Exact reachability on the supplied graph, not road truth. Zero marginal effect does not imply an edge is correct or jointly unimportant. No automatic deletion.'}
    pa.write_json(folder,'topology_single_edge_priority.json',report)
    return report


def from_audit(snapshot, sources, folder):
    path=Path(folder)/'topology_edge_audit.csv'
    if not path.is_file():return {'status':'NOT_AVAILABLE_NO_EDGE_AUDIT','graph_edits_applied':0}
    data=pa.read_csv(path,keep_default_na=False)
    if 'flags' not in data:raise ValueError('Missing edge review flags')
    return edge_priorities(snapshot,data[data['flags'].astype(str).str.strip().ne('')],sources,folder)
