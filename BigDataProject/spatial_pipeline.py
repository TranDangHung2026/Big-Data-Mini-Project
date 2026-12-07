"""R4 source-bound geometry restoration and conservative mapping reconstruction.
Full OSM feature geometry is NOT a legal-turn certificate or proof of atomic
road-segment granularity. No graph edge is silently added or deleted.
"""
from __future__ import annotations
import gzip, hashlib, json, math
from collections import defaultdict
from pathlib import Path
import numpy as np
import pandas as pd
from pyproj import Transformer, Geod
from shapely import STRtree
from shapely.geometry import LineString, Point, shape
from shapely.ops import transform
from shapely import wkt
import project_analysis as pa


class GeometryReference:
    def __init__(self, snapshot, path):
        self.snapshot=snapshot;self.path=Path(path)
        opener=gzip.open if self.path.suffix=='.gz' else open
        with opener(self.path,'rt',encoding='utf-8') as f:data=json.load(f)
        if data.get('bound_vertices_sha256') != pa.digest(snapshot.vfile):
            raise ValueError('Geometry reference does not belong to this vertices snapshot; do not remap IDs by row order')
        self.source_sha256=data['source_geojson_sha256'];self.reference_sha256=pa.digest(self.path)
        self.project=Transformer.from_crs('EPSG:4326','EPSG:32648',always_xy=True).transform
        self.geod=Geod(ellps='WGS84');self.geometries={};self.metric={};self.props={}
        by_id={f['properties']['osm_feature_id']:f for f in data['features']}
        if len(by_id)!=len(data['features']):raise ValueError('Duplicate reference feature IDs')
        checks=[]; enriched=snapshot.vertices.copy()
        for r in snapshot.vertices.to_dict('records'):
            fid=r['osm_feature_id'];vid=int(r['vertex_id'])
            if fid not in by_id:raise ValueError('Missing source geometry: '+fid)
            f=by_id[fid];g=shape(f['geometry'])
            if g.geom_type!='LineString' or g.is_empty or not g.is_valid or len(g.coords)<2:
                raise ValueError('Unsupported source geometry: '+fid)
            projected=transform(self.project,g)
            if projected.length<=0:raise ValueError('Zero-length source geometry: '+fid)
            anchor=wkt.loads(r['geometry_wkt'])
            if anchor.geom_type!='LineString':raise ValueError('Expected representative LineString')
            anchor_distance=max(transform(self.project,Point(c)).distance(projected) for c in anchor.coords)
            original_name=str(r.get('name',''));source_name=str(f['properties'].get('name',''))
            if anchor_distance>1.0 or (original_name and source_name and original_name!=source_name):
                raise ValueError(f'Source binding failed for {fid}: anchor/name mismatch')
            self.geometries[vid]=g;self.metric[vid]=projected;self.props[vid]=f['properties']
            physical=abs(float(self.geod.geometry_length(g)))
            checks.append({'vertex_id':vid,'osm_feature_id':fid,'full_geometry_points':len(g.coords),
                'representative_anchor_max_distance_m':anchor_distance,'physical_geometry_length_m':physical,
                'legacy_stored_length_m':r.get('geometry_total_length_m',''),
                'geometry_source_verified':True,'legal_turns_verified':False,
                'source_index':f['properties'].get('source_feature_index')})
        enriched['representative_piece_wkt']=enriched.geometry_wkt
        enriched['geometry_wkt']=enriched.vertex_id.map(lambda i:self.geometries[int(i)].wkt)
        enriched['physical_geometry_length_m']=enriched.vertex_id.map(lambda i:abs(float(self.geod.geometry_length(self.geometries[int(i)]))))
        enriched['geometry_provenance']='full_source_feature; anchor_checked; not_atomic_segment_certificate'
        self.enriched=enriched;self.checks=pd.DataFrame(checks)
        self.order=sorted(self.metric);self.lines=[self.metric[i] for i in self.order];self.tree=STRtree(self.lines)
        self.edge_set=set(zip(snapshot.edges.src_id.astype(int),snapshot.edges.dst_id.astype(int)))

    def publish(self,folder):
        pa.write_csv(folder,'geometry_source_check.csv',self.checks)
        pa.write_csv(folder,'vertices_enriched.csv',self.enriched)
        return {'verified_full_feature_geometries':len(self.geometries),
                'source_geojson_sha256':self.source_sha256,'reference_sha256':self.reference_sha256,
                'representative_anchor_max_distance_m':float(self.checks.representative_anchor_max_distance_m.max()),
                'graph_edges_changed':0,'interpretation':'Restores whole OSM feature shapes only; legal turns and segmentation remain separate questions'}

    def topology_audit(self,folder):
        # Shared coordinates in the supplied source, never guessed geometric intersections.
        coordsets={};arrival={};departure={};users=defaultdict(set);interior={}
        for vid,g in self.geometries.items():
            pts=[(round(x,7),round(y,7)) for x,y in g.coords];p=self.props[vid]
            one=str(p.get('oneway','')).strip().lower()
            if one in {'yes','1','true'}:arr,dep=set(pts[1:]),set(pts[:-1])
            elif one in {'-1','reverse'}:arr,dep=set(pts[:-1]),set(pts[1:])
            elif one in {'','no','0','false'}:
                if one=='' and str(p.get('junction','')).lower()=='roundabout':arr,dep=set(pts[1:]),set(pts[:-1])
                else:arr=dep=set(pts)
            else:arr=dep=set(pts)  # unknown conditional tags are reported, not certified
            coordsets[vid]=set(pts);arrival[vid]=arr;departure[vid]=dep;interior[vid]=set(pts[1:-1])
            for c in set(pts):users[c].add(vid)
        edges=[]
        for a,b in sorted(self.edge_set):
            common=coordsets[a]&coordsets[b];directed=arrival[a]&departure[b]
            layer_a=str(self.props[a].get('layer','0'));layer_b=str(self.props[b].get('layer','0'))
            flags=[]
            if not common:flags.append('NO_SHARED_SOURCE_COORDINATE')
            elif not directed:flags.append('ONEWAY_TRANSITION_NOT_SUPPORTED')
            if common and layer_a!=layer_b:flags.append('LAYER_DIFFERENCE_REQUIRES_REVIEW')
            edges.append({'src_id':a,'dst_id':b,'shared_source_coordinates':len(common),
                          'direction_supported_at_shared_coordinate':bool(directed),
                          'flags':';'.join(flags),'legal_turn_verified':False})
        frame=pd.DataFrame(edges);pa.write_csv(folder,'topology_edge_audit.csv',frame)
        features=[]
        for vid in self.order:
            inner=sum(len(users[p])>1 for p in interior[vid])
            p=self.props[vid]
            features.append({'vertex_id':vid,'interior_shared_coordinates':inner,'oneway_tag':p.get('oneway',''),
                'junction_tag':p.get('junction',''),'spans_internal_shared_coordinates':inner>0,
                'interpretation':'Shared coordinate is a candidate junction; no node-ID/turn-relation certification'})
        pa.write_csv(folder,'segment_granularity_audit.csv',pd.DataFrame(features))
        result={'source_features':len(features),'features_with_internal_shared_coordinates':sum(r['interior_shared_coordinates']>0 for r in features),
                'edges_without_shared_coordinate':int(frame.shared_source_coordinates.eq(0).sum()),
                'edges_with_unsupported_direction':int((frame.shared_source_coordinates.gt(0)&~frame.direction_supported_at_shared_coordinate).sum()),
                'edges_flagged_for_review':int(frame['flags'].ne('').sum()),
                'edge_modifications_applied':0,'legal_turns_ground_truth_verified':False,
                'limitations':['GeoJSON contains feature polylines, not a complete OSM turn-restriction relation set',
                              'A feature may span internal junctions; this audit does not certify atomic segment granularity']}
        pa.write_json(folder,'topology_source_audit.json',result);return result

    def match(self,coordinates,step=10.0,radius=30.0,allowed_vertices=None):
        """Spatial reconstruction is always HEURISTIC. Ambiguous cases remain REVIEW.
        Score = distance + local-tangent mismatch penalty; no OpenLR relabelling.
        """
        if not math.isfinite(step) or step <= 0 or not math.isfinite(radius) or radius <= 0:
            raise ValueError('Positive finite sampling step/radius required')
        allowed = None if allowed_vertices is None else set(allowed_vertices)
        line=transform(self.project,LineString(coordinates))
        if line.is_empty or line.length<=0:raise ValueError('Degenerate TomTom geometry')
        n=max(3,min(1500,int(math.ceil(line.length/step))+1));distances=np.linspace(0,line.length,n)
        winners=[];dist=[];ambiguous=0
        for d in distances:
            pt=line.interpolate(float(d));q1=line.interpolate(max(0,float(d)-5));q2=line.interpolate(min(line.length,float(d)+5))
            tangent=np.array([q2.x-q1.x,q2.y-q1.y]);norm=float(np.linalg.norm(tangent))
            candidates=self.tree.query(pt.buffer(radius));scored=[]
            for j in candidates:
                if allowed is not None and self.order[int(j)] not in allowed: continue
                g=self.lines[int(j)];delta=float(pt.distance(g))
                if delta>radius:continue
                pos=g.project(pt);r1=g.interpolate(max(0,pos-5));r2=g.interpolate(min(g.length,pos+5))
                v=np.array([r2.x-r1.x,r2.y-r1.y]);denom=norm*float(np.linalg.norm(v))
                align=abs(float(np.dot(v,tangent)/denom)) if denom>0 else 0
                scored.append((delta+5*(1-align),delta,self.order[int(j)]))
            scored.sort()
            if not scored:winners.append(None);continue
            _,delta,vid=scored[0];winners.append(vid);dist.append(delta)
            if len(scored)>1 and scored[1][0]-scored[0][0]<2.0:ambiguous+=1
        sequence=[]; transitions=[]; previous=None
        matched_positions=[i for i,v in enumerate(winners) if v is not None]
        internal_missing=sum(v is None for v in winners[matched_positions[0]:matched_positions[-1]+1]) if matched_positions else 0
        longest_gap=run=0
        for vid in winners:
            if vid is None:
                run+=1; longest_gap=max(longest_gap,run); previous=None
                continue
            run=0
            if previous is not None and previous!=vid: transitions.append((previous,vid))
            if not sequence or sequence[-1]!=vid: sequence.append(vid)
            previous=vid
        forward=sum((a,b) in self.edge_set for a,b in transitions)/len(transitions) if transitions else (1.0 if sequence else 0.0)
        reverse=sum((b,a) in self.edge_set for a,b in transitions)/len(transitions) if transitions else (1.0 if sequence else 0.0)
        covered=len(dist)/n;amb=ambiguous/n;p95=float(np.quantile(dist,.95)) if dist else float('inf')
        flags=[]
        if internal_missing: flags.append('INTERNAL_UNMATCHED_GAP_NOT_BRIDGED')
        if covered<.90:flags.append('INSUFFICIENT_GEOMETRY_COVERAGE')
        if amb>.20:flags.append('AMBIGUOUS_PARALLEL_OR_CROSSING_ROADS')
        if max(forward,reverse)<.90:flags.append('SEQUENCE_CONNECTIVITY_UNVERIFIED')
        if p95>30:flags.append('DISTANCE_TOO_LARGE')
        status='PASS_HEURISTIC' if not flags and sequence else 'REVIEW'
        counts=CounterSafe(winners)
        qa={'mapping_status':status,'geometry_status':'AVAILABLE','geometry_sample_count':n,
            'matched_geometry_ratio':covered,'ambiguous_geometry_ratio':amb,
            'tomtom_osm_mean_distance_m':float(np.mean(dist)) if dist else None,
            'tomtom_osm_p95_distance_m':p95 if math.isfinite(p95) else None,
            'forward_sequence_connectivity_ratio':forward,'reverse_sequence_connectivity_ratio':reverse,
            'sequence_connectivity_ratio':max(forward,reverse),'transition_pairs_checked':len(transitions),
            'internal_unmatched_samples':internal_missing, 'longest_unmatched_run_samples':longest_gap,
            'effective_sample_spacing_m':line.length/(n-1),
            'outside_graph_or_no_candidate_samples':n-len(dist),'direction_status':'UNVERIFIED_GEOMETRY_ORDER',
            'coverage_semantics':'length_sampled_approximation_not_exact_overlap','mapping_flags':json.dumps(flags),
            'mapping_version':'R8-gap-preserving-raw-geometry','source_geometry_sha256':self.reference_sha256}
        ids=list(dict.fromkeys(sequence))
        return ids,qa,{v:counts[v]/n for v in ids}


def CounterSafe(values):
    result=defaultdict(int)
    for v in values:
        if v is not None:result[v]+=1
    return result


def rebuild_identity_mappings(reference,mapping,qa,master,raw_geometries,folder,mode='identity_mismatch'):
    if mode not in {'identity_mismatch','all','off'}:raise ValueError('Invalid mapping_rebuild mode')
    m=mapping.copy();q=qa.copy();ref=master.set_index('node_id').openlr.to_dict()
    old=q.set_index('node_id').master_openlr.to_dict()
    targets=sorted(ref if mode=='all' else [n for n,lr in ref.items() if old.get(n)!=lr]) if mode!='off' else []
    attempts=[];vi=reference.snapshot.vertices.set_index('vertex_id')
    for node in targets:
        raw=raw_geometries.get(node)
        if not raw or raw.get('openlr')!=ref[node]:
            attempts.append({'node_id':node,'old_openlr':old.get(node,''),'current_openlr':ref[node],
                             'action':'NOT_REBUILT_NO_MATCHING_RAW_GEOMETRY','candidate_vertices':0,'quality_status':'REJECT','manual_verified':False});continue
        ids,newqa,weights=reference.match(raw['coordinates'])
        # Multiple raw geometries for a fixed ID require review; latest is not automatically timeless truth.
        if raw.get('distinct_geometry_count',1)>1:
            flags=json.loads(newqa['mapping_flags']);flags.append('MULTIPLE_RAW_GEOMETRIES_IN_WINDOW')
            newqa.update(mapping_status='REVIEW',mapping_flags=json.dumps(flags))
        newqa.update(node_id=node,master_openlr=raw['openlr'],raw_geometry_sha256=raw['geometry_sha256'],raw_geometry_timestamp=raw['timestamp'])
        newrows=[{'node_id':node,'sequence':j,'osm_feature_id':str(vi.loc[vid,'osm_feature_id']),
                  'structural_vertex_id':vid,'mapping_method':'R4_raw_geometry_full_source_polyline',
                  'mapping_status':newqa['mapping_status'],'sample_support_fraction':weights[vid]} for j,vid in enumerate(ids,1)]
        # Even a failed reconstruction replaces stale identity with an empty/REVIEW candidate set.
        # It is not labelled PASS merely because the OpenLR strings now agree.
        m=pd.concat([m[m.node_id!=node],pd.DataFrame(newrows)],ignore_index=True)
        q=pd.concat([q[q.node_id!=node],pd.DataFrame([newqa])],ignore_index=True)
        attempts.append({'node_id':node,'old_openlr':old.get(node,''),'current_openlr':ref[node],
                         'action':'REBUILT_FROM_MATCHING_RAW_GEOMETRY','candidate_vertices':len(ids),
                         'quality_status':newqa['mapping_status'],'manual_verified':False})
    # A stable identity is not proof that geometry stayed fixed across the observation window.
    changing={n for n,g in raw_geometries.items() if g.get('distinct_geometry_count',1)>1}
    if changing:
        for ix in q.index[q.node_id.isin(changing)]:
            text=q.at[ix,'mapping_flags'] if 'mapping_flags' in q else ''
            try:flags=json.loads(text) if isinstance(text,str) and text else []
            except (ValueError,TypeError):flags=[]
            if not isinstance(flags,list):flags=[]
            if 'MULTIPLE_RAW_GEOMETRIES_IN_WINDOW' not in flags:flags.append('MULTIPLE_RAW_GEOMETRIES_IN_WINDOW')
            q.at[ix,'mapping_flags']=json.dumps(flags);q.at[ix,'mapping_status']='REVIEW'
        m.loc[m.node_id.isin(changing),'mapping_status']='REVIEW'
    pa.write_csv(folder,'mapping_effective.csv',m);pa.write_csv(folder,'mapping_qa_effective.csv',q)
    pa.write_csv(folder,'mapping_rebuild_report.csv',pd.DataFrame(attempts,columns=['node_id','old_openlr','current_openlr','action','candidate_vertices','quality_status','manual_verified']))
    report={'requested_nodes':len(targets),'rebuilt_nodes':sum(r['action']=='REBUILT_FROM_MATCHING_RAW_GEOMETRY' for r in attempts),
            'rebuilt_pass_heuristic':sum(r['quality_status']=='PASS_HEURISTIC' for r in attempts),
            'original_files_modified':False,'manual_ground_truth_claim':False,'nodes_with_changing_raw_geometry_flagged':len(changing),
            'policy':'Replace stale mapping only using current returned geometry; failures stay REVIEW/REJECT'}
    pa.write_json(folder,'mapping_rebuild_summary.json',report)
    return m,q,report
