"""Behavioral tests for offline safety, semantic integrity and freshness claims."""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

WORKSHOP = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(WORKSHOP))
from cube_stack import lab as module


class CubeLabTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.lab = module.CubeDorisLab(live=False, run_id='unit_test', output_dir=self.temp.name)
        self.identity = {'id': 'a' * 64, 'started_at': '2026-12-12T12:00:00Z',
                         'running': True, 'restart_count': 0, 'run_id': 'unit_test'}

    def ready_for_verification(self):
        self.lab.live = self.lab.base.live = True
        self.lab._prepared = self.lab._cube_started = True
        self.lab._instance = dict(self.identity)
        self.lab._auth = {'status': 'LIVE_AUTH_VERIFIED'}
        self.lab._baselines = {'batch1': {'snapshot_id': 101}, 'batch2': {'snapshot_id': 202}}

    def test_offline_every_stage_blocks_process_and_network(self):
        with patch.object(module, 'http', side_effect=AssertionError('Network called')), \
             patch.object(self.lab.base, '_command', side_effect=AssertionError('Process called')):
            results = [self.lab.prepare_base(), self.lab.publish_batch('batch1'),
                       self.lab.compare_base('batch1'), self.lab.start_cube(),
                       self.lab.cube_query(self.lab.semantic_queries()['totals']),
                       self.lab.generated_sql(self.lab.semantic_queries()['totals']),
                       self.lab.metadata(), self.lab.verify_cube('batch1'),
                       self.lab.verify_cube('batch2'), self.lab.diagnostics(), self.lab.cleanup()]
            self.assertTrue(all(result['status'] == 'SKIPPED_LIVE' for result in results))
            self.assertEqual(self.lab.report()['status'], 'LIVE_INTEGRATION_SKIPPED')
            self.assertFalse(self.lab.env_file.exists())
            with self.assertRaisesRegex(RuntimeError, 'offline'):
                self.lab._request('GET', '/readyz')

    def test_semantic_oracle_preserves_distinct_ticket_grain(self):
        self.assertEqual(self.lab.expected_metrics('batch1')['totals'], [{'event_count': 2, 'ticket_count': 2}])
        final = self.lab.expected_metrics('batch2')
        self.assertEqual(final['totals'], [{'event_count': 5, 'ticket_count': 4}])
        self.assertEqual(final['high_priority'], [{'event_count': 3, 'ticket_count': 3}])
        self.assertEqual(sum(row['event_count'] for row in final['by_priority']), 5)
        # Ticket 101 occurs under both low and high; grouped distinct counts are
        # not additive. This guards against silently replacing countDistinct.
        self.assertEqual(sum(row['ticket_count'] for row in final['by_priority']), 5)

    def test_metrics_reject_loss_duplicates_and_missing_fields(self):
        for count in [1.5, True, '1.0', None, -1]:
            with self.subTest(count=count), self.assertRaises(RuntimeError):
                module.normalize_metrics([{'event_count': count, 'ticket_count': 1}])
        for rows in [[], [{'event_count': 1}], [{'event_count': 1, 'ticket_count': 1}] * 2]:
            with self.subTest(rows=rows), self.assertRaises(RuntimeError):
                module.normalize_metrics(rows)
        with self.assertRaisesRegex(RuntimeError, 'Duplicate'):
            module.normalize_metrics([{'priority': 'high', 'event_count': 1, 'ticket_count': 1}] * 2,
                                     by_priority=True)
        actual = module.normalize_metrics([{'TicketEvents.event_count': '9007199254740993',
                                            'TicketEvents.ticket_count': '4'}], cube=True)
        self.assertEqual(actual[0]['event_count'], 9007199254740993)

    def test_continue_wait_retries_with_current_no_cache_protocol(self):
        self.ready_for_verification()
        query = self.lab.semantic_queries()['totals']
        data = [{'TicketEvents.event_count': '2', 'TicketEvents.ticket_count': '2'}]
        with patch.object(self.lab, '_request', side_effect=[{'error': 'Continue wait'}, {'data': data}]) as request, \
             patch.object(module.time, 'sleep'):
            result = self.lab.cube_query(query)
        self.assertEqual(result['attempts'], 2)
        self.assertEqual(result['data'], data)
        for call in request.call_args_list:
            self.assertEqual(call.args, ('POST', '/cubejs-api/v1/load'))
            self.assertEqual(call.kwargs['payload'], {'query': query, 'cache': 'no-cache'})
            self.assertNotIn('renewQuery', call.kwargs['payload'])

    def test_load_errors_and_missing_data_never_pass_as_success(self):
        self.ready_for_verification()
        for result in [{'error': 'Permission denied'}, {}, {'data': None}, []]:
            with self.subTest(result=result), patch.object(self.lab, '_request', return_value=result), \
                 self.assertRaises(RuntimeError):
                self.lab.cube_query(self.lab.semantic_queries()['totals'])
        with patch.object(self.lab, '_request') as request, self.assertRaises(TimeoutError):
            self.lab.cube_query(self.lab.semantic_queries()['totals'], timeout=0)
        request.assert_not_called()

    def test_generated_sql_retains_parameters_and_uses_get(self):
        self.ready_for_verification()
        query = self.lab.semantic_queries()['high_priority']
        with patch.object(self.lab, '_request', return_value={'sql': {'sql': ['SELECT ? AS p', ['high']]}}) as request:
            result = self.lab.generated_sql(query)
        self.assertEqual(result, {'sql': 'SELECT ? AS p', 'parameters': ['high']})
        self.assertEqual(request.call_args.args[0], 'GET')
        self.assertTrue(request.call_args.args[1].startswith('/cubejs-api/v1/sql?query='))

    def _verify(self, batch, *, corrupt_group=False, identity=None):
        expected = self.lab.expected_metrics(batch)
        queries = self.lab.semantic_queries()
        direct = self.lab.direct_sql()
        def cube_query(query, cache):
            name = next(name for name, candidate in queries.items() if candidate == query)
            rows = [dict(row) for row in expected[name]]
            if corrupt_group and name == 'by_priority':
                rows[0]['priority'] = 'medium' if rows[0]['priority'] != 'medium' else 'low'
            return {'data': [{('TicketEvents.' + key): value for key, value in row.items()} for row in rows],
                    'used_pre_aggregations': {}, 'cache_policy': cache, 'attempts': 1}
        def doris(sql):
            return expected[next(name for name, value in direct.items() if value == sql)]
        with patch.object(self.lab, '_identity', return_value=identity or self.identity), \
             patch.object(self.lab, 'generated_sql', return_value={'sql': 'SELECT * FROM lake.lab_unit_test.ticket_events', 'parameters': []}), \
             patch.object(self.lab, 'cube_query', side_effect=cube_query), \
             patch.object(self.lab.base, 'doris_query', side_effect=doris):
            return self.lab.verify_cube(batch)

    def test_live_report_requires_two_batches_and_same_instance_freshness(self):
        self.ready_for_verification()
        self.assertEqual(self.lab.report()['status'], 'LIVE_INCOMPLETE')
        first = self._verify('batch1')
        self.assertEqual(first['freshness']['status'], 'BASELINE_ESTABLISHED')
        self.assertEqual(self.lab.report()['status'], 'LIVE_INCOMPLETE')
        second = self._verify('batch2')
        self.assertEqual(second['freshness']['status'], 'LIVE_FRESHNESS_VERIFIED')
        self.assertEqual(second['freshness']['totals_after'], [{'event_count': 5, 'ticket_count': 4}])
        self.assertEqual(self.lab.report()['status'], 'LIVE_CUBE_INTEGRATION_VERIFIED')

    def test_equal_total_counts_cannot_hide_incorrect_grouping(self):
        self.ready_for_verification()
        with self.assertRaisesRegex(AssertionError, 'semantic mismatch'):
            self._verify('batch1', corrupt_group=True)
        self.assertEqual(self.lab.report()['status'], 'LIVE_INCOMPLETE')

    def test_restarted_cube_and_unchanged_snapshot_fail_freshness(self):
        self.ready_for_verification()
        self._verify('batch1')
        restarted = dict(self.identity, started_at='2026-12-12T12:05:00Z', restart_count=1)
        with self.assertRaisesRegex(AssertionError, 'restarted or replaced'):
            self._verify('batch2', identity=restarted)
        self.lab._baselines['batch2']['snapshot_id'] = 101
        with self.assertRaisesRegex(AssertionError, 'new Iceberg snapshot'):
            self._verify('batch2')
        self.assertEqual(self.lab.report()['status'], 'LIVE_INCOMPLETE')

    def test_auth_requires_403_and_actual_business_vocabulary(self):
        self.lab.live = True
        model = {'name': 'TicketEvents', 'title': module.BUSINESS_TITLES['TicketEvents'],
                 'measures': [{'name': name, 'shortTitle': module.BUSINESS_TITLES[name]} for name in module.MEASURES],
                 'dimensions': [{'name': 'TicketEvents.priority', 'shortTitle': module.BUSINESS_TITLES['TicketEvents.priority']}]}
        def request(method, path, *, authenticated=True):
            if not authenticated:
                raise module.LabHTTPError(403, method, 'http://localhost' + path, 'no token')
            return {'cubes': [model]}
        with patch.object(self.lab, '_request', side_effect=request):
            result = self.lab._require_auth()
        self.assertEqual(result['status'], 'LIVE_AUTH_VERIFIED')
        with patch.object(self.lab, '_request', return_value={'cubes': [model]}), \
             self.assertRaisesRegex(AssertionError, 'unauthenticated'):
            self.lab._require_auth()
        with patch.object(self.lab, '_request', side_effect=module.LabHTTPError(401, 'GET', 'http://localhost', 'wrong status')), \
             self.assertRaisesRegex(AssertionError, 'Expected unauthenticated'):
            self.lab._require_auth()

    def test_cleanup_never_removes_foreign_cube_or_base_volumes(self):
        self.lab.live = True
        self.lab.env_file.write_text('CUBE_LAB_RUN_ID=unit_test\n')
        with patch.object(self.lab, '_command', side_effect=['a' * 64, 'another_run']) as command, \
             patch.object(self.lab.base, 'cleanup', return_value={'status': 'clean'}) as base, \
             self.assertRaisesRegex(RuntimeError, 'belongs to another run'):
            self.lab.cleanup()
        base.assert_called_once_with(stop_stack=False)
        self.assertFalse(any('down' in call.args[0] for call in command.call_args_list))

    def test_batch2_cannot_be_published_before_cube_baseline(self):
        self.ready_for_verification()
        with patch.object(self.lab.base, 'publish_batch') as publish, \
             self.assertRaisesRegex(RuntimeError, 'Verify batch1'):
            self.lab.publish_batch('batch2')
        publish.assert_not_called()

    def test_run_id_cannot_escape_namespace_or_output_folder(self):
        for value in ['../elsewhere', 'bad-name', "x'; DROP TABLE t", 'A', 'x' * 49]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                module.CubeDorisLab(run_id=value, output_dir=self.temp.name)

    def test_rendered_model_uses_a_validated_literal_not_node_vm_globals(self):
        model = self.lab.rendered_model()
        self.assertIn("const namespace = 'lab_unit_test'", model)
        self.assertNotIn('process.env', model)
        self.assertNotIn('__LAB_NAMESPACE__', model)

    def test_api_port_override_matches_the_compose_run_configuration(self):
        lab = module.CubeDorisLab(live=True, run_id='unit_test',
                                  output_dir=self.temp.name, api_port=14017)
        lab._baselines['batch1'] = {'snapshot_id': 101}
        with patch.object(lab, '_command', return_value=''), \
             patch.object(lab.base, 'doris_query', return_value=[]), \
             patch.object(lab, '_request', return_value={}), \
             patch.object(lab, '_require_auth', return_value={}), \
             patch.object(lab, '_identity', return_value=self.identity):
            lab.start_cube()
        configuration = dict(line.split('=', 1) for line in lab.env_file.read_text().splitlines())
        self.assertEqual(configuration['CUBE_LAB_API_PORT'], '14017')
        self.assertEqual(lab.cube_url, 'http://127.0.0.1:14017')


if __name__ == '__main__':
    unittest.main()
