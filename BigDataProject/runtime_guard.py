"""R8.2: observable, content-based runtime invariants; no repair or recovery.

This module never writes input data, starts Spark, changes a failed run to PASS,
or creates a directory. The controller publishes its report flat in results/.
"""
from __future__ import annotations
import sys
sys.dont_write_bytecode = True
import hashlib
import json
import os
import stat
from pathlib import Path, PurePosixPath

VERSION = 'R8.2-invariance-diagnostics'
_EDITOR_FILES = frozenset({'settings.json', 'launch.json', 'tasks.json', 'extensions.json'})
_REPARSE = getattr(stat, 'FILE_ATTRIBUTE_REPARSE_POINT', 0x400)


def is_link(path):
    """Do not follow Windows junctions or any other reparse point either."""
    try:
        s = Path(path).lstat()
    except FileNotFoundError:
        return False
    return stat.S_ISLNK(s.st_mode) or bool(getattr(s, 'st_file_attributes', 0) & _REPARSE)


def signature(path):
    """Hash actual bytes, checking metadata on both sides of the read."""
    path = Path(path)
    if is_link(path):
        raise ValueError('Symlink/reparse point is not an immutable regular file')
    before = path.stat()
    if not stat.S_ISREG(before.st_mode):
        raise ValueError('Not a regular file')
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b''):
            h.update(block)
    after = path.stat()
    if (before.st_size, before.st_mtime_ns, before.st_ino) != (after.st_size, after.st_mtime_ns, after.st_ino):
        raise RuntimeError('File changed while hashing')
    if is_link(path):
        raise RuntimeError('File became a symlink/reparse point while hashing')
    return {'bytes': after.st_size, 'mtime_ns': after.st_mtime_ns, 'sha256': h.hexdigest()}


def scan_project(root):
    """List directories and link paths WITHOUT descending into links/junctions."""
    root = Path(root).resolve()
    directories, links, errors = set(), [], []
    stack = [root]
    while stack:
        parent = stack.pop()
        try:
            with os.scandir(parent) as it:
                entries = list(it)
        except OSError as exc:
            errors.append({'path': parent.relative_to(root).as_posix(), 'error': f'{type(exc).__name__}: {exc}'})
            continue
        for entry in entries:
            path = Path(entry.path)
            rel = path.relative_to(root).as_posix()
            try:
                if is_link(path):
                    links.append(rel)
                    continue
                if entry.is_dir(follow_symlinks=False):
                    directories.add(rel)
                    stack.append(path)
            except OSError as exc:
                errors.append({'path': rel, 'error': f'{type(exc).__name__}: {exc}'})
    return {'directories': sorted(directories), 'links': sorted(links), 'errors': errors}


def _relative(name):
    # Old Windows manifests used backslashes in relative paths.
    text = str(name).replace('\\', '/')
    p = PurePosixPath(text)
    if not text or p.is_absolute() or '..' in p.parts or ':' in text:
        raise ValueError('Unsafe relative project path')
    return p.as_posix()


def editor_directory(root, relative):
    """Narrow recognition, NOT attribution of who created a folder.

    Only two root-level editor auxiliaries are recognized, and their contents
    must match the schema below. No exclusion is permitted inside results/.
    """
    try:
        name = _relative(relative)
        if name not in {'.vscode', '.ipynb_checkpoints'}:
            return False
        folder = Path(root) / name
        if is_link(folder) or not folder.is_dir():
            return False
        for p in folder.iterdir():
            if is_link(p) or not p.is_file():
                return False
            if name == '.vscode':
                # VS Code accepts JSON-with-comments; inspect exact names/types,
                # not a JSON parser that would reject legitimate JSONC.
                if p.name not in _EDITOR_FILES:
                    return False
            else:
                if not p.name.endswith('-checkpoint.ipynb') or p.stat().st_size > 32 * 1024**2:
                    return False
                obj = json.loads(p.read_text(encoding='utf-8-sig'))
                if not isinstance(obj, dict) or not isinstance(obj.get('cells'), list) or obj.get('nbformat') != 4:
                    return False
        return True
    except (OSError, ValueError, TypeError):
        return False


def read_raw_state(path):
    """Same metadata fingerprint as R6/R7; retain names for exact later diffs.

    This is a change detector, not a replacement for raw payload SHA-256.
    Import lazily: diagnose_run.py needs only the Python standard library.
    """
    from raw_pipeline import RawSource
    source = RawSource(path)
    try:
        obj = {'names': source.names, 'directory_state': source.directory_state,
               'archive_state': source.start_signature}
        source.assert_unchanged()
        fingerprint = hashlib.sha256(json.dumps(obj, sort_keys=True).encode()).hexdigest()
        # JSON-normalize tuples so persisted and in-memory reports compare equally.
        return {'fingerprint': fingerprint, **json.loads(json.dumps(obj))}
    finally:
        source.close()


def raw_differences(before, after):
    if not before or not after:
        return {'details_available': False, 'reason': 'No before/after metadata inventory; do not infer the changed filename.'}
    a, b = before.get('directory_state'), after.get('directory_state')
    if a is None or b is None:
        return {'details_available': True, 'kind': 'archive',
                'before': before.get('archive_state'), 'after': after.get('archive_state')}
    added = sorted(set(b) - set(a))
    removed = sorted(set(a) - set(b))
    modified = [{'path': name, 'before': a[name], 'after': b[name]}
                for name in sorted(set(a) & set(b)) if list(a[name]) != list(b[name])]
    return {'details_available': True, 'kind': 'directory', 'added': added, 'removed': removed,
            'modified': modified, 'payload_names_added': sorted(set(after['names'])-set(before['names'])),
            'payload_names_removed': sorted(set(before['names'])-set(after['names'])),
            'interpretation': 'Metadata/name changes only; no cause or author is inferred.'}


def inspect(project):
    """Inspect the frozen inputs and project layout; does not modify project state."""
    root, folder = Path(project.root), Path(project.results)
    issues, warnings, refs, metadata_only = [], [], [], []
    for name, old in sorted(project.input_signatures.items()):
        expected = {'bytes': old[0], 'mtime_ns': old[1], 'sha256': old[2]}
        row = {'path': name, 'expected': expected}
        try:
            current = signature(name)
            row['actual'] = current
            if (current['bytes'], current['sha256']) != (expected['bytes'], expected['sha256']):
                row['difference'] = 'CONTENT_OR_SIZE_CHANGED'
                refs.append(row)
            elif current['mtime_ns'] != expected['mtime_ns']:
                row['difference'] = 'METADATA_ONLY_CONTENT_HASH_EQUAL'
                metadata_only.append(row)
        except (OSError, ValueError, RuntimeError) as exc:
            row.update(difference='MISSING_UNREADABLE_OR_UNSTABLE', error=f'{type(exc).__name__}: {exc}')
            refs.append(row)
    if refs:
        issues.append({'code': 'REFERENCE_INPUT_CHANGED', 'paths': [r['path'] for r in refs]})
    if metadata_only:
        warnings.append({'code': 'REFERENCE_MTIME_ONLY', 'paths': [r['path'] for r in metadata_only],
                         'interpretation': 'Same size and SHA-256 at both boundaries; metadata changes are recorded, not treated as a change of input bytes.'})

    expected_code = {name: h for name, h in project.status.get('code_sha256', {}).items()
                     if Path(name).suffix in {'.py', '.scala'}}
    changed_code, code_details = [], []
    for name, old_hash in sorted(expected_code.items()):
        try:
            current = signature(root / name)
            if current['sha256'] == old_hash:
                continue
            detail = {'path': name, 'expected_sha256': old_hash, 'actual_sha256': current['sha256']}
        except (OSError, ValueError, RuntimeError) as exc:
            detail = {'path': name, 'expected_sha256': old_hash, 'error': f'{type(exc).__name__}: {exc}'}
        changed_code.append(name)
        code_details.append(detail)
    try:
        new_code = sorted(p.name for p in root.iterdir() if p.suffix in {'.py', '.scala'}
                          and p.name not in expected_code and (p.is_file() or is_link(p)))
    except OSError as exc:
        new_code = []
        issues.append({'code': 'PROJECT_UNREADABLE', 'detail': f'{type(exc).__name__}: {exc}'})
    changed_code.extend(new_code)
    code_details.extend({'path': n, 'difference': 'NEW_CODE_FILE_AFTER_FREEZE'} for n in new_code)
    if changed_code:
        issues.append({'code': 'CODE_CHANGED', 'paths': changed_code})

    tree = scan_project(root)
    before_dirs = {_relative(x) for x in project.dirs_before}
    new_dirs = sorted(set(tree['directories']) - before_dirs)
    editor_dirs = [name for name in new_dirs if editor_directory(root, name)]
    unexpected = [name for name in new_dirs if name not in editor_dirs]
    if editor_dirs:
        warnings.append({'code': 'EDITOR_AUXILIARY_DIRECTORY', 'paths': editor_dirs,
                         'interpretation': 'Recognized narrow editor layout outside results; creator not attributed. Pipeline does not create these folders.'})
    if unexpected:
        issues.append({'code': 'UNEXPECTED_PROJECT_DIRECTORY', 'paths': unexpected})
    if tree['errors']:
        issues.append({'code': 'PROJECT_SCAN_FAILED', 'detail': tree['errors']})
    old_links = set(getattr(project, 'links_before', []))
    new_links = sorted(set(tree['links']) - old_links)
    if new_links:
        issues.append({'code': 'NEW_SYMLINK_OR_REPARSE_POINT', 'paths': new_links})
    unsafe_output = []
    try:
        if is_link(folder) or not folder.is_dir():
            unsafe_output.append('results/')
        else:
            unsafe_output = sorted(p.name for p in folder.iterdir() if is_link(p) or not p.is_file())
    except OSError as exc:
        unsafe_output.append(f'{type(exc).__name__}: {exc}')
    if unsafe_output:
        issues.append({'code': 'RESULTS_NOT_FLAT_OR_LINK', 'paths': unsafe_output})

    raw = {'checked': False}
    window = project.status.get('window_selection')
    if window:
        expected = window.get('source_metadata_fingerprint')
        raw = {'checked': True, 'expected_fingerprint': expected, 'actual_fingerprint': None,
               'unchanged': False}
        try:
            p = Path(project.cfg['raw_source']).expanduser()
            source = (p if p.is_absolute() else root/p).resolve()
            current = read_raw_state(source)
            raw['actual_fingerprint'] = current['fingerprint']
            raw['unchanged'] = bool(expected and expected == current['fingerprint'])
            if not raw['unchanged']:
                raw['differences'] = raw_differences(getattr(project, 'raw_guard_start', None), current)
        except (OSError, ValueError, RuntimeError) as exc:
            raw['error'] = f'{type(exc).__name__}: {exc}'
        if not raw['unchanged']:
            issues.append({'code': 'RAW_SNAPSHOT_CHANGED_OR_UNREADABLE', 'detail': raw})
    return {'version': VERSION, 'run_id': project.status.get('run_id'), 'passed': not issues,
            'issues': issues, 'warnings': warnings, 'reference_differences': refs,
            'reference_metadata_only_changes': metadata_only, 'code_differences': code_details,
            'code_changed_during_run': changed_code, 'all_new_project_directories': new_dirs,
            'recognized_editor_auxiliary_directories': editor_dirs,
            'unexpected_new_project_directories': unexpected, 'raw_snapshot': raw,
            'policy': 'No input repair, no automatic approval of failed runs. Input bytes/code/raw selection remain guarded. results must remain flat.'}


def render(report, *, limit=12):
    lines = [f"GUARD R8.2: {'PASS' if report.get('passed') else 'FAILED'} | run_id={report.get('run_id', '?')}"]
    for group, prefix in [('issues', 'BLOCK'), ('warnings', 'NOTE')]:
        for item in report.get(group, []):
            lines.append(f"{prefix}: {item.get('code', 'UNKNOWN')}")
            paths = item.get('paths', [])
            for name in paths[:limit]:
                lines.append('  - ' + str(name))
            if len(paths) > limit:
                lines.append(f'  ... {len(paths)-limit} more; see results/input_output_guard.json')
            if item.get('code') == 'RAW_SNAPSHOT_CHANGED_OR_UNREADABLE':
                raw = item.get('detail', {})
                if isinstance(raw, dict):
                    if raw.get('error'): lines.append('  ' + raw['error'])
                    delta = raw.get('differences', {})
                    for field in ('added', 'removed', 'modified', 'payload_names_added', 'payload_names_removed'):
                        values = delta.get(field, [])
                        for value in values[:limit]:
                            lines.append('  ' + field + ': ' + str(value.get('path') if isinstance(value, dict) else value))
                    if not delta.get('details_available', False):
                        lines.append('  Old manifest has no per-file before/after inventory; do not guess the changed raw file.')
    return '\n'.join(lines)


def diagnose_last_run(root):
    """Read the OLD manifest only; never start a run, rehash raw or rewrite evidence."""
    root = Path(root).resolve()
    folder = root / 'results'
    path = folder / 'run_manifest.json'
    if is_link(folder) or is_link(path):
        raise ValueError('Refusing linked results/manifest')
    before = path.read_bytes()
    m = json.loads(before.decode('utf-8-sig'))
    if not isinstance(m, dict): raise ValueError('Manifest must be a JSON object')
    report = m.get('input_output_guard')
    if not isinstance(report, dict):
        issues = []
        for key, code in [('reference_inputs_changed_during_run', 'REFERENCE_INPUT_CHANGED'),
                          ('code_changed_during_run', 'CODE_CHANGED'),
                          ('unexpected_new_project_directories', 'UNEXPECTED_PROJECT_DIRECTORY')]:
            paths = m.get(key, [])
            if paths:
                issues.append({'code': code, 'paths': paths if isinstance(paths, list) else [str(paths)]})
        if m.get('raw_snapshot_metadata_unchanged_at_finish') is False:
            issues.append({'code': 'RAW_SNAPSHOT_CHANGED_OR_UNREADABLE', 'detail': {}})
        if m.get('state') == 'FAILED_INPUT_OR_OUTPUT_GUARD' and not issues:
            issues.append({'code': 'LEGACY_MANIFEST_HAS_NO_DETAILED_CAUSE'})
        report = {'version': 'legacy-manifest-read-only', 'run_id': m.get('run_id'),
                  'passed': not issues, 'issues': issues, 'warnings': []}
    result = {'run_id': m.get('run_id'), 'recorded_state': m.get('state'),
              'recorded_error': m.get('error'), 'recorded_guard_error': m.get('guard_error'),
              'guard': report, 'stages': m.get('stages', {}),
              'lock_present': (folder/'.project_run.lock').exists(),
              'read_only': True, 'spark_started': False, 'raw_reparsed': False,
              'previous_run_reclassified_as_pass': False,
              'interpretation': 'Historical manifest diagnosis, not verification/recovery of scientific results.'}
    if path.read_bytes() != before:
        raise RuntimeError('Manifest changed while diagnosing; another run may be active')
    return result


def print_last_run(root):
    report = diagnose_last_run(root)
    print('Trạng thái lượt trước:', report['recorded_state'], '| Run ID:', report['run_id'], flush=True)
    if report['recorded_error']: print('Lỗi được lưu:', report['recorded_error'], flush=True)
    print(render(report['guard']), flush=True)
    if report['lock_present']:
        print('Còn run lock: không chạy chồng/không xóa lock khi tiến trình có thể vẫn chạy.', flush=True)
    print('Chỉ đọc manifest cũ; không chạy Spark, không sửa raw, không đổi FAILED thành PASS.', flush=True)
    return report
