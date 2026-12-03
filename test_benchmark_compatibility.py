"""CPU-only regression tests. Run: python -m unittest test_benchmark_compatibility -v."""
import argparse
import copy
import hashlib
import importlib
import io
import logging
from contextlib import redirect_stderr
import sys
from types import SimpleNamespace
from unittest import mock
from pathlib import Path
import tempfile
import unittest

import yaml
import pipeline_common as pipeline
import retrieval_common as retrieval
import run_mcp_benchmark as mcp


class BenchmarkCompatibilityTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.rows = retrieval.synthetic_examples('edgar')
        for row in self.rows:
            row.pop('split')
        self.metadata = {
            'format_version': pipeline.PARQUET_FORMAT, 'kind': 'benchmark',
            'schema': pipeline.BENCHMARK_SCHEMA, 'domain': 'edgar',
            'evidence_schema': pipeline.EVIDENCE_SCHEMAS['edgar'],
            'item_count': len(self.rows),
            'items_sha256': hashlib.sha256(b''.join(pipeline.canonical(row) + b'\n' for row in self.rows)).hexdigest(),
            'file': '/old/server/edgar.parquet',
        }
        self.path = self.root / 'edgar.parquet'
        staged = pipeline._write_parquet_temporary(self.path, pipeline.BENCHMARK_CODEC, self.rows)
        staged.replace(self.path)
        self.write_metadata(self.metadata)

    def write_metadata(self, metadata):
        target = pipeline.metadata_path_for(self.path)
        pipeline._stage_metadata(target, {'benchmark': metadata}).replace(target)

    def parse(self, *flags):
        parser = argparse.ArgumentParser()
        retrieval.add_benchmark_arguments(parser)
        args = parser.parse_args(flags)
        retrieval.validate_benchmark_args(parser, args)
        return args

    def test_parquet_and_json_roundtrip(self):
        metadata, rows = pipeline.read_benchmark(self.path)
        self.assertEqual(rows, self.rows)
        self.assertEqual(metadata, self.metadata)
        json_path = self.root / 'edgar.json'
        pipeline.write_envelope(json_path, 'benchmark', self.metadata, self.rows)
        self.assertEqual(pipeline.read_benchmark(json_path)[1], self.rows)

    def test_checksum_and_count_are_enforced(self):
        for key, value, message in [('items_sha256', '0' * 64, 'checksum'), ('item_count', 999, 'item count')]:
            with self.subTest(key=key):
                metadata = dict(self.metadata, **{key: value})
                self.write_metadata(metadata)
                with self.assertRaisesRegex(pipeline.PipelineError, message):
                    pipeline.read_benchmark(self.path)

    def test_missing_sidecar_is_rejected(self):
        pipeline.metadata_path_for(self.path).unlink()
        with self.assertRaisesRegex(pipeline.PipelineError, 'Input file not found'):
            pipeline.read_benchmark(self.path)

    def test_unlabelled_splits_are_not_invented(self):
        logger = logging.getLogger('test')
        benchmark = retrieval.load_benchmark(self.path, 'all', 1, 42, logger)
        self.assertEqual(len(benchmark.examples), 5)
        self.assertTrue(all('split' not in row for row in benchmark.examples))
        with self.assertRaisesRegex(pipeline.PipelineError, '--split all'):
            retrieval.load_benchmark(self.path, 'test', 1, 42, logger)
        repeated = retrieval.load_benchmark(self.path, 'all', 1, 42, logger)
        self.assertEqual(benchmark.examples, repeated.examples)

    def test_cli_defaults_and_revision(self):
        args = self.parse('--smoke-test')
        self.assertEqual(args.per_level, 4)
        self.assertEqual(args.split, 'all')
        self.assertEqual(args.input, pipeline.ARTIFACTS_DIR / 'benchmarks/edgar.filtered10.parquet')
        self.assertEqual(args.model, 'Qwen/Qwen3.5-4B')
        self.assertEqual(args.revision, retrieval.DEFAULT_REVISION)
        self.assertEqual(self.parse('--model', 'another/model').revision, 'main')
        self.assertEqual(self.parse('--model', 'another/model', '--revision', 'abc').revision, 'abc')

    def test_generator_and_filter_cli_defaults(self):
        class ParsedArguments(Exception):
            pass

        for module_name in ('generate_edgar_benchmark', 'generate_broker_benchmark', 'filter_benchmark'):
            module = importlib.import_module(module_name)
            for flags, expected in (([], [30, 20, 10]), (['--filter-per-size', '30'], [30]),
                                    (['--filter-per-size', '10', '30'], [10, 30])):
                with self.subTest(module=module_name, flags=flags):
                    captured = []
                    original_parse = argparse.ArgumentParser.parse_args

                    def capture(parser, *args, **kwargs):
                        captured.append(original_parse(parser, *args, **kwargs))
                        raise ParsedArguments

                    with mock.patch.object(sys, 'argv', [module_name + '.py', *flags]), \
                            mock.patch.object(argparse.ArgumentParser, 'parse_args', capture):
                        with self.assertRaises(ParsedArguments):
                            module.main()
                    self.assertEqual(captured[0].filter_per_size, expected)
                    self.assertEqual(pipeline.filter_per_sizes(captured[0]), sorted(expected, reverse=True))
                    self.assertEqual(pipeline.filter_options(captured[0]),
                                     dict(pipeline.DEFAULT_FILTER, per_size=max(expected)))
                    self.assertEqual([path.name for path in pipeline.filtered_paths(Path('x/edgar.parquet'), captured[0])],
                                     [f'edgar.filtered{size}.parquet' for size in sorted(expected, reverse=True)])

    def test_default_sampling_per_difficulty_and_context_size(self):
        rows = [{'difficulty': level, 'context_size': size,
                 'base_id': f'L{level}b{base}', 'example_id': f'L{level}b{base}s{size}'}
                for level in pipeline.LEVELS for size in range(4, 52) for base in range(35)]
        selected, report = pipeline.select_balanced(rows, pipeline.DEFAULT_FILTER)
        self.assertEqual(len(selected), 46 * 10 * len(pipeline.LEVELS))
        self.assertEqual(len(report), 46 * len(pipeline.LEVELS))
        self.assertTrue(all(entry['selected'] == entry['requested'] == 10 for entry in report))
        self.assertEqual(selected, pipeline.select_balanced(reversed(rows), pipeline.DEFAULT_FILTER)[0])
        larger, _ = pipeline.select_balanced(rows, dict(pipeline.DEFAULT_FILTER, per_size=30))
        self.assertTrue(selected < larger)
        short, report = pipeline.select_balanced(rows[:3], pipeline.DEFAULT_FILTER)
        self.assertFalse(short)  # Context size 4 is out of range.
        short, report = pipeline.select_balanced(rows[35:38], pipeline.DEFAULT_FILTER)
        self.assertEqual(len(short), 3)
        self.assertEqual(report[0]['selected'], 3)

    def test_all_runners_accept_model_and_revision(self):
        for name in ('run_llm_benchmark', 'run_knowledge_graph_benchmark_v3', 'run_mcp_benchmark', 'run_rag_benchmark'):
            module = importlib.import_module(name)
            for flags, model, revision in (([], retrieval.DEFAULT_MODEL, retrieval.DEFAULT_REVISION),
                                           (['--model', 'another/model'], 'another/model', 'main'),
                                           (['--model', 'another/model', '--revision', 'abc'], 'another/model', 'abc')):
                with self.subTest(runner=name, flags=flags), \
                        mock.patch.object(sys, 'argv', [name + '.py', *flags]), \
                        mock.patch.object(module, 'run_benchmark', return_value=0) as run:
                    self.assertEqual(module.main(), 0)
                    args = run.call_args.args[1]
                    self.assertEqual(args.model, model)
                    self.assertEqual(args.revision, revision)

    def test_blank_model_or_revision_is_rejected(self):
        for flags in (('--model', ''), ('--model', '  '), ('--revision', '  ')):
            with self.subTest(flags=flags), redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as error:
                    self.parse(*flags)
                self.assertEqual(error.exception.code, 2)

    def test_selected_model_reaches_vllm(self):
        args = self.parse('--model', 'another/model', '--revision', 'release')
        engine = mock.Mock()
        engine.get_tokenizer.return_value.apply_chat_template.return_value = [1, 2]
        engine.generate.return_value = [SimpleNamespace(prompt_token_ids=[1, 2], outputs=[])]
        torch = mock.Mock()
        torch.cuda.is_available.return_value = True
        torch.cuda.device_count.return_value = 1
        torch.cuda.get_device_properties.return_value.total_memory = 2**30
        vllm = mock.Mock()
        vllm.LLM.return_value = engine
        hub = mock.Mock()
        hub.HfApi.return_value.model_info.return_value.sha = 'a' * 40
        with mock.patch.dict(sys.modules, {'torch': torch, 'vllm': vllm, 'huggingface_hub': hub}), \
                mock.patch.object(retrieval, '_version', return_value='test'):
            backend = retrieval.VLLMBackend(args, logging.getLogger('test'))
        hub.HfApi.return_value.model_info.assert_called_once_with('another/model', revision='release', timeout=30)
        self.assertEqual(vllm.LLM.call_args.kwargs['model'], 'another/model')
        self.assertEqual(vllm.LLM.call_args.kwargs['revision'], 'a' * 40)
        self.assertEqual(backend.info['model'], 'another/model')

    def test_semantic_model_loader_without_bundled_files(self):
        for domain in ('edgar', 'broker'):
            with self.subTest(domain=domain):
                path = self.root / f'{domain}.yaml'
                text = (f'format_version: portable-evidence-semantics-v1\ndomain: {domain}\n'
                        'physical_table: evidence\ndialect: sqlite\n')
                path.write_text(text, encoding='utf-8')
                self.assertEqual(mcp.load_semantic_model(path, domain), text)
                other_domain = 'broker' if domain == 'edgar' else 'edgar'
                with self.assertRaisesRegex(pipeline.PipelineError, 'domain'):
                    mcp.load_semantic_model(path, other_domain)
        with self.assertRaisesRegex(pipeline.PipelineError, 'Semantic model not found'):
            mcp.load_semantic_model(self.root / 'missing.yaml', 'edgar')

    @unittest.skipUnless((Path(__file__).parent / 'semantic_models/edgar.yaml').is_file(),
                         'Optional semantic_models/edgar.yaml is not included in the source-only bundle')
    def test_semantic_model_matches_schema_and_hides_answers(self):
        model_path = Path(__file__).parent / 'semantic_models/edgar.yaml'
        text = mcp.load_semantic_model(model_path, 'edgar')
        model = yaml.safe_load(text)
        schema = pipeline.EVIDENCE_SCHEMAS['edgar']
        self.assertEqual(set(model['columns']), set(pipeline.evidence_fields(schema)))
        self.assertEqual(model['grain']['version_history_key'], schema['history_key'])
        for field in schema['fields']:
            self.assertEqual(model['columns'][field['name']]['data_type'], mcp.SQL_TYPES[field['type']])
            self.assertEqual(model['columns'][field['name']]['nullable'], field['nullable'])
        for row in self.rows:
            self.assertNotIn(row['example_id'], text)
            for identity in row['golden_evidence_ids']:
                self.assertNotIn(identity, text)

    def test_sqlite_window_functions_and_read_only_contract(self):
        args = argparse.Namespace(sql_timeout=2.0, max_result_rows=1000)
        schema = pipeline.EVIDENCE_SCHEMAS['edgar']
        rows = self.rows[0]['evidence_list']
        sql = '''WITH versions AS (
          SELECT evidence_id, ROW_NUMBER() OVER (
            PARTITION BY cik, taxonomy, concept, unit, "start", "end"
            ORDER BY filed DESC) AS position FROM evidence
        ) SELECT evidence_id FROM versions WHERE position = 1'''
        ids, _, _ = mcp.execute_sql(sql, rows, schema, args)
        self.assertEqual(ids, [rows[-1]['evidence_id']])
        with self.assertRaises(Exception):
            mcp.execute_sql('DELETE FROM evidence', rows, schema, args)

    def test_payload_excludes_private_fields(self):
        row = copy.deepcopy(self.rows[0])
        payload = pipeline.retriever_payload(row, pipeline.EVIDENCE_SCHEMAS['edgar'])
        self.assertEqual(set(payload), {'question', 'evidence_list'})
        self.assertNotIn('golden_evidence_ids', payload)
        self.assertNotIn('private_answer', payload)


if __name__ == '__main__':
    unittest.main()
