"""Bank source grain, lifecycle isolation, policy contracts and secret boundaries.

SQL fixtures use SQLite as an independent arithmetic/join oracle; they do not
claim to prove Doris or Cube server integration. The live CI notebook does that.
"""
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from cube_bank_lab import lab as module
from cube_bank_lab.data import PRODUCTS, SCHEMAS, datasets, expected_metrics, validate_datasets
from cube_bank_lab.models import direct_metric_sql, product_sql, render_model
from cube_bank_lab.startup import allocate_ports


class BankDataModelTests(unittest.TestCase):
    def test_both_customer_service_ownership_chains_are_explicit(self):
        data = datasets()
        self.assertEqual(len(data['service_events']), 6)
        self.assertEqual({r['customer_id'] for r in data['customers']}, {'C001', 'C002'})
        self.assertEqual({r['manager_id'] for r in data['representatives']}, {'manager_101', 'manager_202'})
        for customer in data['customers']:
            events = [e for e in data['service_events'] if e['customer_id'] == customer['customer_id']]
            self.assertEqual(len(events), 3)
            self.assertEqual(len({e['ticket_id'] for e in events}), 2)
            self.assertEqual({e['representative_id'] for e in events}, {customer['representative_id']})

    def test_wrong_service_rep_branch_and_conflicting_ticket_owner_are_rejected(self):
        for change in ('representative', 'branch', 'ticket', 'duplicate'):
            rows = datasets()
            if change == 'representative':
                rows['service_events'][0]['representative_id'] = 'R202'
            elif change == 'branch':
                rows['representatives'][0]['branch_id'] = '202'
            elif change == 'ticket':
                rows['service_events'][-1]['ticket_id'] = rows['service_events'][0]['ticket_id']
            else:
                rows['service_events'].append(dict(rows['service_events'][0]))
            with self.subTest(change=change), self.assertRaises(ValueError):
                validate_datasets(rows)

    def test_mutating_notebook_copy_never_changes_canonical_dataset(self):
        data = datasets()
        data['customers'][0]['customer_name'] = 'modified'
        self.assertEqual(datasets()['customers'][0]['customer_name'], 'Noa Cohen')

    def test_product_sql_does_not_multiply_facts_and_totals_match_sources(self):
        database = sqlite3.connect(':memory:')
        self.addCleanup(database.close)
        database.row_factory = sqlite3.Row
        for table, schema in SCHEMAS.items():
            columns = ', '.join(name + ' ' + ('NUMERIC' if kind.startswith('DECIMAL') else 'INTEGER' if kind == 'BIGINT' else 'TEXT')
                                for name, kind in schema)
            database.execute(f'CREATE TABLE {table} ({columns})')
            database.executemany(f"INSERT INTO {table} VALUES ({','.join('?' for _ in schema)})",
                                 [[row[name] for name, _ in schema] for row in datasets()[table]])
        for branch in (None, '101', '202'):
            for product, expected in expected_metrics(branch).items():
                query = direct_metric_sql('lab_test', product, branch).replace('lake.lab_test.', '')
                actual = dict(database.execute(query).fetchone())
                module.assert_metrics(actual, expected)
        rows = [dict(row) for row in database.execute(product_sql('lab_test')['Customer360'].replace('lake.lab_test.', ''))]
        self.assertEqual(len(rows), 2)
        for row in rows:
            expected = expected_metrics(row['branch_id'])['Customer360']
            for metric in ('total_deposits', 'total_loans', 'service_event_count', 'service_ticket_count'):
                self.assertEqual(str(row[metric]), str(expected[metric]).split('.')[0])
        for product, count in [('Customers', 2), ('Deposits', 4), ('Loans', 4), ('Service', 6)]:
            rows = database.execute(product_sql('lab_test')[product].replace('lake.lab_test.', '')).fetchall()
            self.assertEqual(len(rows), count)

    def test_namespace_sql_injection_is_rejected(self):
        for value in (None, '../other', 'lab_bad;DROP TABLE x', 'lab_foo.bar', 'other'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                render_model(value)
        self.assertEqual(module.sql_literal("O'Neil", 'STRING'), "'O''Neil'")
        self.assertEqual(module.sql_literal('2026-12-15', 'DATE'), "DATE '2026-12-15'")

    @unittest.skipUnless(shutil.which('node'), 'Node.js checks model/config contracts')
    def test_generated_model_private_cubes_public_views_and_branch_policies(self):
        script = r"""
const vm = require('vm');
const cubes = {}, views = {};
const sandbox = {securityContext:{branch_id:'101'}};
sandbox.cube = (name, model)=>{ cubes[name]=model; sandbox[name]=name; };
sandbox.view = (name, model)=>{ views[name]=model; };
vm.runInNewContext(process.argv[1], sandbox);
for (const [name, model] of Object.entries(cubes)) {
  if (model.public !== false) throw Error('Direct cube public: ' + name);
}
for (const [name, model] of Object.entries(views)) {
  if (!model.public || model.cubes.length !== 1) throw Error('View contract');
  const restricted = model.access_policy.find(p=>p.group==='branch_manager');
  const filter = restricted.row_level.filters[0];
  if (filter.member!=='branch_id' || filter.operator!=='equals' || filter.values[0]!=='101')
    throw Error('Missing branch policy: ' + name);
  if (!model.cubes[0].includes.includes('branch_id')) throw Error('Missing branch dimension');
}
console.log(JSON.stringify({cubes:Object.keys(cubes),views:Object.keys(views)}));
"""
        result = subprocess.run(['node', '-e', script, render_model('lab_test')], capture_output=True, text=True, check=True)
        observed = json.loads(result.stdout)
        self.assertEqual(set(observed['views']), set(PRODUCTS))
        self.assertEqual(set(observed['cubes']), {v['base'] for v in PRODUCTS.values()})

    @unittest.skipUnless(shutil.which('node'), 'Node.js checks verified context mapping')
    def test_cube_context_mapping_rejects_mismatched_sub_branch_and_groups(self):
        script = r"""
process.env.BANK_RESTRICTED = 'true';
const c = require(process.argv[1]);
for (const branch of ['101','202']) {
 const valid={sub:'manager_'+branch,branch_id:branch,groups:['branch_manager']};
 if(c.extendContext({securityContext:valid}).securityContext.branch_id!==branch) throw Error('valid rejected');
 if(c.contextToGroups({securityContext:valid})[0]!=='branch_manager') throw Error('groups not mapped');
}
for (const claims of [{}, {sub:'manager_101',branch_id:'202',groups:['branch_manager']},
 {sub:'manager_101',branch_id:'101',groups:['demo_all']},
 {sub:'manager_101',branch_id:'101',groups:['branch_manager','demo_all']}]) {
 let rejected=false;try{c.extendContext({securityContext:claims});}catch(e){rejected=true;}
 if(!rejected) throw Error('invalid accepted');
}
"""
        subprocess.run(['node', '-e', script, str(WORKSHOP / 'cube_bank_lab/conf/cube.js')], check=True, capture_output=True)


class BankLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.lab = module.BankLab(live=False, restricted=True, run_id='unit_bank', output_dir=self.temp.name)

    def test_offline_methods_never_call_docker_network_or_select_ports(self):
        with patch.object(module, 'http', side_effect=AssertionError('HTTP called')), \
             patch.object(self.lab.base, '_command', side_effect=AssertionError('Docker called')), \
             patch.object(module, 'allocate_ports', side_effect=AssertionError('Ports probed')):
            for result in (self.lab.prepare(), self.lab.start_cube(), self.lab.verify(), self.lab.cleanup()):
                self.assertEqual(result['status'], 'SKIPPED_LIVE')
            with self.assertRaisesRegex(RuntimeError, 'offline'):
                self.lab._cube_request('GET', '/readyz')
        self.assertIsNone(self.lab._env_file)

    def test_instances_own_different_projects_secrets_and_no_global_environment(self):
        before = dict(os.environ)
        second = module.BankLab(run_id='other_bank', output_dir=Path(self.temp.name) / 'other')
        self.assertEqual(dict(os.environ), before)
        self.assertNotEqual(self.lab._api_secret, second._api_secret)
        self.assertNotEqual(self.lab.base_project, second.base_project)
        self.assertEqual(self.lab.base.compose[3], self.lab.base_project)
        self.assertNotIn('ai-polaris-lab', self.lab.base.compose)

    def test_runtime_credentials_are_outside_reports_and_are_removed(self):
        self.lab._create_runtime()
        self.addCleanup(lambda: self.lab._runtime.cleanup() if self.lab._runtime else None)
        env = self.lab._env_file
        self.assertNotIn(self.lab.output_dir, env.parents)
        self.assertIn(self.lab._api_secret, env.read_text(encoding='utf-8'))
        for path in self.lab.output_dir.rglob('*'):
            if path.is_file():
                text = path.read_text(encoding='utf-8')
                self.assertNotIn(self.lab._api_secret, text)
                self.assertNotIn(self.lab._db_password, text)
        with self.assertRaisesRegex(RuntimeError, 'credential'):
            self.lab._record('bad', {'secret': self.lab._api_secret})
        self.lab.live = True
        self.assertFalse(self.lab.cleanup()['volumes_deleted'])
        self.assertFalse(env.exists())

    def test_command_error_and_saved_log_redact_runtime_secrets(self):
        log = self.lab.base.output_dir / 'failure.log'
        raw = 'Docker error: ' + self.lab._api_secret + ' ' + self.lab._db_password
        log.write_text(raw, encoding='utf-8')
        with patch.object(self.lab.base, '_command', side_effect=RuntimeError(raw)):
            with self.assertRaises(RuntimeError) as raised:
                self.lab._command(['docker', 'compose'], 'failure', 30)
        for value in (self.lab._api_secret, self.lab._db_password):
            self.assertNotIn(value, str(raised.exception))
            self.assertNotIn(value, log.read_text(encoding='utf-8'))

    def test_repeated_seed_attempt_fails_before_any_command(self):
        self.lab.live = self.lab._prepare_attempted = True
        with patch.object(self.lab.base, '_command', side_effect=AssertionError('Should not execute')):
            with self.assertRaisesRegex(RuntimeError, 'do not resend'):
                self.lab.prepare()

    def test_foreign_existing_project_is_not_claimed_or_cleaned_up(self):
        self.lab.live = True
        with patch.object(self.lab, '_project_containers', return_value=['a' * 12]):
            with self.assertRaisesRegex(RuntimeError, 'already owns'):
                self.lab.prepare()
        self.assertFalse(self.lab._owns_base)
        with patch.object(self.lab.base, '_command', side_effect=AssertionError('Foreign project stop')):
            self.lab.cleanup()

    def test_cleanup_targets_only_two_owned_projects_without_volumes(self):
        self.lab.live = self.lab._owns_base = self.lab._owns_cube = True
        self.lab._create_runtime()
        with patch.object(self.lab, '_project_containers', return_value=[]), \
             patch.object(self.lab.base, '_command', return_value='') as command:
            report = self.lab.cleanup()
        args = [call.args[0] for call in command.call_args_list]
        self.assertEqual(len(args), 2)
        self.assertEqual({a[a.index('--project-name')+1] for a in args}, {self.lab.base_project, self.lab.cube_project})
        self.assertTrue(all('down' in a and '-v' not in a and '--volumes' not in a for a in args))
        self.assertFalse(report['volumes_deleted'])

    def test_port_plan_is_offline_and_public_auth_has_no_token(self):
        ports = allocate_ports(live=False, output_dir=Path(self.temp.name))
        self.assertFalse(ports['ports_checked'])
        config = self.lab.client_for('manager_101')
        self.assertNotIn(config.token, json.dumps(self.lab.plan()) + repr(config) + json.dumps(config.public_context()))

    def test_generated_sql_requires_bound_branch_not_just_selected_column(self):
        config = self.lab.client_for('manager_101')
        query = {'measures': ['Customer360.total_deposits']}
        self.lab.live = True
        for statement, parameters in [('SELECT branch_id FROM bank', ['101']),
                                      ('SELECT 1 FROM bank WHERE branch_id = ?', ['202'])]:
            with patch.object(self.lab, '_cube_request', return_value={'sql': {'sql': [statement, parameters]}}), \
                 self.assertRaisesRegex(AssertionError, 'predicate'):
                self.lab._sql_evidence(config, query)
        with patch.object(self.lab, '_cube_request', return_value={'sql': {'sql': ['SELECT 1 FROM bank WHERE `branch_id` = ?', ['101']]}}):
            self.assertTrue(self.lab._sql_evidence(config, query)['branch_scope_verified'])


if __name__ == '__main__':
    unittest.main()
