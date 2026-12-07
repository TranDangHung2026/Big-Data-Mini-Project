"""R4.1.1 regressions: no network, Spark, or writes outside system TEMP.

Uses the observed two-field marker schema and literal-backslash-n framing;
traffic observations here are synthetic, not scientific evidence.
"""
import sys
sys.dont_write_bytecode = True
import copy
import hashlib
import io
import json
import sqlite3
import tempfile
import unittest
import zipfile
from pathlib import Path
from datetime import datetime, timezone

import raw_contract as rc
import raw_pipeline as rp
from raw_contract import parse_commit, RawFrames



LEGACY = {'batch_timestamp': '2026-10-22T00:00:00+07:00',
          'topology_version': 'N225-v2-identity-overlay'}


class CommitTests(unittest.TestCase):
    def test_observed_legacy_marker_without_commit_time(self):
        x = parse_commit(LEGACY, expected_topology='N225-v2-identity-overlay')
        self.assertFalse(x.time_recorded); self.assertIsNone(x.committed_time)
        self.assertIsNone(x.audit_fields()['committed_at_utc'])
    def test_no_input_mutation(self):
        x = copy.deepcopy(LEGACY); parse_commit(x); self.assertEqual(x, LEGACY)
    def test_full_marker(self):
        x = parse_commit({**LEGACY, 'committed_at': '2026-10-22T00:00:15+07:00', 'valid': 225})
        self.assertTrue(x.time_recorded); self.assertEqual(x.committed_time.second, 15)
    def test_equivalent_timezones(self):
        x = parse_commit(LEGACY, expected_batch=rc.timestamp('2026-10-21T17:00:00Z', 'test'))
        self.assertEqual(x.batch_time, rc.timestamp('2026-10-21T17:00:00Z', 'test'))
    def test_explicit_null_not_treated_as_missing(self):
        with self.assertRaisesRegex(ValueError, 'committed_at'): parse_commit({**LEGACY,'committed_at': None})
    def test_explicit_empty_not_treated_as_missing(self):
        with self.assertRaises(ValueError): parse_commit({**LEGACY,'committed_at': ''})
    def test_malformed_commit_time(self):
        with self.assertRaises(ValueError): parse_commit({**LEGACY,'committed_at': 'bad'})
    def test_naive_commit_time(self):
        with self.assertRaises(ValueError): parse_commit({**LEGACY,'committed_at': '2026-10-22T00:00:20'})
    def test_backdated_commit_time(self):
        with self.assertRaises(ValueError): parse_commit({**LEGACY,'committed_at': '2026-10-21T23:59:59+07:00'})
    def test_missing_batch_timestamp(self):
        with self.assertRaisesRegex(ValueError, 'batch_timestamp'): parse_commit({'topology_version':'N225-v2-identity-overlay'})
    def test_invalid_or_naive_batch_timestamp(self):
        for x in (None, True, 17, '', 'bad', '2026-10-22T00:00:00'):
            with self.subTest(value=x),self.assertRaises(ValueError): parse_commit({**LEGACY,'batch_timestamp':x})
    def test_wrong_version_rejected(self):
        with self.assertRaises(ValueError): parse_commit(LEGACY,expected_topology='wrong')
    def test_wrong_folder_timestamp_rejected(self):
        with self.assertRaises(ValueError): parse_commit(LEGACY,expected_batch=rc.timestamp('2026-10-22T01:00:00+07:00', 'test'))
    def test_invalid_count_rejected(self):
        for value in (True,-1,'225',None):
            with self.subTest(value=value), self.assertRaises(ValueError): parse_commit({**LEGACY,'valid':value})
    def test_nonobject_refused(self):
        with self.assertRaises(ValueError): parse_commit([])


class FrameTests(unittest.TestCase):
    def parse(self,data,**kw):
        f=RawFrames(io.BytesIO(data),**kw)
        v=[rp.strict_json(payload.decode('utf-8-sig')) for _,payload in f]
        self.assertEqual(f.digest.hexdigest(),hashlib.sha256(data).hexdigest())
        self.assertEqual(f.bytes_read,len(data))
        return v,f
    def test_plain_jsonl(self):
        v,f=self.parse(b'{"a":1}\n{"a":2}\n');self.assertEqual(v,[{'a':1},{'a':2}]);self.assertEqual(f.framing,'jsonl')
    def test_observed_literal_backslash_n(self):
        v,f=self.parse(b'{"a":1}\\n{"a":2}\\n');self.assertEqual(len(v),2);self.assertEqual(f.escaped_separators,2)
    def test_mixed_separators(self):
        v,f=self.parse(b'{"a":1}\\n{"a":2}\n');self.assertEqual(len(v),2);self.assertEqual(f.framing,'mixed_jsonl_and_literal_backslash_n')
    def test_newline_inside_json_string_is_preserved(self):
        original=[{'message':'A\nB','literal':r'A\nB'},{'message':'Đường Trần Hưng Đạo'}]
        data=b'\\n'.join(json.dumps(x,ensure_ascii=False).encode() for x in original)
        v,_=self.parse(data);self.assertEqual(v,original)
    def test_escaped_quotes_and_backslashes(self):
        original=[{'quote':'"n"','path':'C:\\new\\test\\','value':'x\\"y'}, {'z':[{},'a\nb']}]
        v,_=self.parse(b'\\n'.join(json.dumps(x).encode() for x in original));self.assertEqual(v,original)
    def test_all_chunk_boundaries(self):
        data=b'\xef\xbb\xbf'+json.dumps({'a':'Đường\nA\\'},ensure_ascii=False).encode()+b'\\n{"b":2}\r\n'
        for size in range(1,35):
            with self.subTest(chunk=size):
                v,_=self.parse(data,chunk_bytes=size);self.assertEqual(v,[{'a':'Đường\nA\\'},{'b':2}])
    def test_large_file_of_small_records_allowed(self):
        v,_=self.parse(b'{}\\n'*10000,max_record_bytes=16,max_bytes=100000);self.assertEqual(len(v),10000)
    def test_oversized_record_rejected(self):
        with self.assertRaises(ValueError): self.parse(b'{"big":"'+b'x'*40+b'"}',max_record_bytes=20)
    def test_total_byte_limit_enforced(self):
        with self.assertRaises(ValueError): self.parse(b'{}\n'*20,max_bytes=20)
    def test_actual_crlf(self):
        v,_=self.parse(b'{}\r\n{}\r\n');self.assertEqual(len(v),2)
    def test_no_final_separator(self):
        v,_=self.parse(b'{"a":1}');self.assertEqual(v,[{'a':1}])
    def test_whitespace_only_not_a_record(self):
        v,_=self.parse(b' \n\r\n  ');self.assertEqual(v,[])
    def test_bad_trailing_escape_not_hidden(self):
        with self.assertRaises(ValueError): self.parse(b'{}\\')
    def test_garbage_not_hidden(self):
        with self.assertRaises(ValueError): self.parse(b'{}junk\\n{}')
    def test_nonfinite_not_accepted(self):
        with self.assertRaises(ValueError): self.parse(b'{"x":NaN}\\n')
    def test_invalid_literal_inside_string_not_repaired(self):
        with self.assertRaises(ValueError): self.parse(b'{"x":"\\q"}\\n')
    def test_reader_single_pass(self):
        f=RawFrames(io.BytesIO(b'{}'));list(f)
        with self.assertRaises(RuntimeError): list(f)


if __name__ == "__main__": unittest.main()
