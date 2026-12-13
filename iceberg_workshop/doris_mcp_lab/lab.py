"""Notebook 05c: a fresh Polaris/Doris table and a scoped MCP reader.

Only the setup helper uses the existing local administrator connection. The
official MCP server receives a separate SELECT-only account for this run's table.
Import and offline operations perform no Docker, database or network work.
"""
from __future__ import annotations

import json
import secrets
from pathlib import Path

from polaris_stack.lab import PolarisLab, http


def metric_rows(records, *, by_priority=False, high_only=False):
    selected = [row for row in records if not high_only or row['priority'] == 'high']
    if by_priority:
        return [dict(priority=priority, **metric_rows([row for row in selected
                    if row['priority'] == priority])[0])
                for priority in sorted({row['priority'] for row in selected})]
    return [{'event_count': len(selected), 'ticket_count': len({row['ticket_id'] for row in selected})}]


class DorisMcpLab:
    def __init__(self, live=False, run_id=None, output_dir=None):
        self.live = bool(live)
        self.base = PolarisLab(live=live, run_id=run_id, output_dir=output_dir)
        self.run_id = self.base.run_id
        self.output_dir = Path(output_dir) if output_dir else (
            Path(__file__).resolve().parents[1] / 'outputs' / ('notebook05c_' + self.run_id))
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.base.output_dir = self.output_dir / 'polaris'
        self.base.output_dir.mkdir(exist_ok=True)
        self.reader_user = 'mcp_' + self.run_id
        self._reader_password = secrets.token_urlsafe(24)
        self._reader_created = False
        self._prepared = False
        self._baselines = {}
        self._mcp_verified = {}
        self._record('plan', self.plan())

    @property
    def qualified_table(self):
        return f'`lake`.`{self.base.namespace}`.`{self.base.table}`'

    def _record(self, name, result):
        (self.output_dir / (name + '.json')).write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str), encoding='utf-8')
        return result

    def _skip(self, action):
        return {'status': 'SKIPPED_LIVE', 'action': action, 'reason': 'live=False; no Docker or network calls'}

    def _expected(self, batch):
        if batch not in {'batch1', 'batch2'}:
            raise ValueError('batch must be batch1 or batch2')
        return self.base.expected1 if batch == 'batch1' else self.base.expected_all

    def expected_metrics(self, batch):
        records = self._expected(batch)
        return {'totals': metric_rows(records), 'by_priority': metric_rows(records, by_priority=True),
                'high_priority': metric_rows(records, high_only=True)}

    def queries(self):
        measures = 'COUNT(*) AS event_count, COUNT(DISTINCT ticket_id) AS ticket_count'
        return {
            'totals': f'SELECT {measures} FROM {self.qualified_table}',
            'by_priority': f'SELECT priority, {measures} FROM {self.qualified_table} GROUP BY priority ORDER BY priority',
            'high_priority': f"SELECT {measures} FROM {self.qualified_table} WHERE priority = 'high'",
        }

    def plan(self):
        return {'status': 'PLAN_ONLY', 'live': self.live, 'run_id': self.run_id,
                'table': self.qualified_table, 'doris_mysql': self.base.config['doris_mysql'],
                'doris_http': self.base.config['doris_url'], 'data_source': 'external Iceberg via Polaris and MinIO',
                'mcp_server': 'official apache/doris-mcp-server 1.0.0', 'transport': 'stdio',
                'mcp_compatibility': 'narrow release-label version parser adapter; native checks remain active',
                'openai_client': 'official OpenAI Python SDK, Responses API',
                'expected_metrics': self.expected_metrics('batch2'),
                'grain': 'accepted event history; not the current state of each ticket',
                'api_key': 'entered locally; never included in the plan or MCP child environment'}

    def prepare_base(self, *, build=True):
        if not self.live:
            return self._skip('prepare_base')
        if self._prepared:
            raise RuntimeError('This run already has a pipeline; continue with its batch cells')
        print('Starting the Polaris/Doris workshop services...', flush=True)
        self.base.start(build=build)
        self.base.wait_ready()
        self.base.bootstrap()
        available = http('GET', self.base.config['flink_url'] + '/overview', timeout=30)
        if int(available.get('slots-available', 0)) < 2:
            raise RuntimeError('This experiment needs two free Flink slots; finish the earlier workshop run first')
        pipeline = self.base.create_pipeline()
        self._prepared = True
        version = self._admin_query('SELECT @@version AS version, @@version_comment AS version_comment', ())
        return self._record('base_prepared', {'status': 'LIVE_BASE_PREPARED', 'pipeline': pipeline,
                                             'doris_version': version})

    def publish_batch(self, batch):
        self._expected(batch)
        if not self.live:
            return self._skip('publish_' + batch)
        if not self._prepared:
            raise RuntimeError('Run prepare_base first')
        if batch == 'batch2' and 'batch1' not in self._mcp_verified:
            raise RuntimeError('Verify batch1 through the official MCP server before publishing batch2')
        return self.base.publish_batch(batch)

    def ensure_batch_published(self, batch):
        """Publish once, or recheck an already verified Kafka append without sending.

        This does not verify the transformed table or change completed stages.
        The notebook must still run compare_base and its independent MCP checks.
        An uncertain attempt must never be retried by producing the batch again.
        """
        self._expected(batch)
        if not self.live:
            return self._skip('ensure_publish_' + batch)
        if not self._prepared:
            raise RuntimeError('Run prepare_base first')
        if batch == 'batch2' and 'batch1' not in self._mcp_verified:
            raise RuntimeError('Verify batch1 through the official MCP server before publishing batch2')

        recovery = (' No messages sent. Do not resend or clear the batch state. '
                    'Collect the first publish error and diagnostics; if delivery cannot '
                    'be verified, clean up this run, restart the kernel and run the notebook '
                    'from the beginning.')
        sent = getattr(self.base, '_sent', None)
        deliveries = getattr(self.base, '_kafka_batches', None)
        if not isinstance(sent, dict) or not isinstance(deliveries, dict):
            raise RuntimeError('Stored Kafka delivery state is missing or malformed.' + recovery)
        if batch == 'batch1' and ('batch2' in sent or 'batch2' in deliveries):
            raise RuntimeError('batch2 was already attempted; batch1 can no longer be checked '
                               'as the first snapshot. Continue with batch2, or use a fresh run '
                               'to repeat the first snapshot. No messages sent.')
        if batch not in sent:
            if batch in deliveries:
                raise RuntimeError(f'{batch} has delivery proof without its attempt marker.' + recovery)
            return self.publish_batch(batch)

        confirmed = 'KAFKA_OFFSETS_VERIFIED_PENDING_TABLE_VERIFICATION'
        if sent[batch] != confirmed:
            raise RuntimeError(f'{batch} was already attempted, but its Kafka delivery is uncertain.' + recovery)
        records = self.base.batch1 if batch == 'batch1' else self.base.batch2
        expected_start = 0 if batch == 'batch1' else len(self.base.batch1)
        expected_end = expected_start + len(records)
        expected_proof = {'status': confirmed, 'batch': batch, 'source_records': len(records),
                          'start_offset': expected_start, 'end_offset': expected_end}
        proof = deliveries.get(batch)
        valid_proof = (isinstance(proof, dict)
                       and all(proof.get(name) == value for name, value in expected_proof.items())
                       and all(type(proof.get(name)) is int
                               for name in ('source_records', 'start_offset', 'end_offset')))
        if not valid_proof:
            raise RuntimeError(f'{batch} has missing or inconsistent Kafka delivery proof.' + recovery)

        try:
            current_end = self.base._kafka_end_offset('offset_recheck_' + batch)
        except Exception as exc:
            raise RuntimeError(f'Could not recheck the Kafka offset for {batch}. No messages sent. '
                               'Restore Kafka connectivity and retry this cell; do not resend '
                               'or clear the batch state.') from exc
        if type(current_end) is not int or current_end != expected_end:
            raise RuntimeError(f'Cannot reuse {batch}: Kafka end offset is {current_end!r}; '
                               f'expected {expected_end}.' + recovery)
        return self._record('kafka_reuse_' + batch, {
            'status': 'LIVE_KAFKA_ALREADY_PUBLISHED', 'batch': batch,
            'source_records': len(records), 'start_offset': expected_start,
            'end_offset': expected_end, 'current_end_offset': current_end, 'messages_sent': 0,
            'note': 'Existing Kafka delivery proof and current offset verified; no messages sent. '
                    'Run compare_base() to verify the transformed Iceberg and Doris data.',
        })

    def compare_base(self, batch):
        expected = self._expected(batch)
        if not self.live:
            return self._skip('compare_base_' + batch)
        if batch == 'batch2' and 'batch1' not in self._baselines:
            raise RuntimeError('Compare the first batch before the second batch')
        previous = self._baselines['batch1']['snapshot_id'] if batch == 'batch2' else None
        result = self.base.compare_engines(expected, previous_snapshot=previous)
        self._baselines[batch] = result
        return result

    def prepare_mcp_account(self):
        if not self.live:
            return self._skip('prepare_mcp_account')
        if 'batch1' not in self._baselines:
            raise RuntimeError('Verify the first batch in Doris before creating its MCP reader')
        if self._reader_created:
            raise RuntimeError('The reader was already created for this run')
        try:
            self._admin_query("CREATE USER %s@'%%' IDENTIFIED BY %s",
                              (self.reader_user, self._reader_password))
            self._reader_created = True
            self._admin_query(f"GRANT SELECT_PRIV ON {self.qualified_table} TO %s@'%%'",
                              (self.reader_user,))
        except Exception:
            raise RuntimeError('Could not create the scoped MCP reader. Collect diagnostics, then clean up this run.') from None
        return self._record('mcp_reader', {'status': 'LIVE_READER_CREATED', 'table': self.qualified_table,
                                          'user': self.reader_user, 'privilege': 'SELECT_PRIV on this table only',
                                          'password': 'held in kernel memory; not recorded'})

    def _admin_query(self, sql, parameters):
        """Use native MySQL so credential SQL is not logged as an HTTP body."""
        if not self.live:
            raise RuntimeError('Administrative SQL is available only for a live run')
        import pymysql
        host, port = self.base.config['doris_mysql'].rsplit(':', 1)
        with pymysql.connect(host=host, port=int(port), user='root', password='',
                             database='information_schema', charset='utf8mb4',
                             cursorclass=pymysql.cursors.DictCursor,
                             autocommit=True, connect_timeout=15,
                             read_timeout=30, write_timeout=30) as connection:
            with connection.cursor() as cursor:
                cursor.execute(sql, parameters)
                return cursor.fetchall() if cursor.description else []

    @property
    def mcp_config(self):
        if not self.live or not self._reader_created:
            raise RuntimeError('Run the live data and MCP reader preparation cells first')
        from .bridge import MCPConfig
        host, port = self.base.config['doris_mysql'].rsplit(':', 1)
        return MCPConfig(host=host, port=int(port), user=self.reader_user,
                         password=self._reader_password, catalog='lake',
                         database=self.base.namespace, table=self.base.table)

    def record_mcp(self, batch, result):
        self._expected(batch)
        if not self.live:
            return self._skip('record_mcp_' + batch)
        if batch not in self._baselines:
            raise RuntimeError('Compare the base engines before accepting MCP results')
        if result.get('status') != 'MCP_LIVE_VERIFIED':
            raise AssertionError('Official Doris MCP verification has not completed')
        # Validate actual results independently of a status string supplied by the caller.
        expected = self.expected_metrics(batch)
        cases = result.get('checks', {})
        if set(cases) != set(expected) or any(cases[name].get('rows') != rows for name, rows in expected.items()):
            raise AssertionError('MCP rows differ from the independent Python calculation')
        self._mcp_verified[batch] = result
        return self._record('mcp_' + batch, result)

    def report(self):
        complete = (set(self._baselines) == {'batch1', 'batch2'}
                    and set(self._mcp_verified) == {'batch1', 'batch2'}
                    and self._baselines['batch1']['snapshot_id'] != self._baselines['batch2']['snapshot_id'])
        status = 'OFFLINE_ONLY' if not self.live else ('LIVE_DORIS_MCP_VERIFIED' if complete else 'LIVE_INCOMPLETE')
        return self._record('doris_mcp_report', {'status': status, 'run_id': self.run_id,
            'table': self.qualified_table, 'base_comparisons': self._baselines,
            'mcp_checks': self._mcp_verified, 'openai_api': 'USER_TRIGGERED_ONLY; not part of automatic checks',
            'scope': 'Official MCP server, read-only reader, schema discovery and exact metrics in two snapshots'})

    def diagnostics(self):
        try:
            return self.base.diagnostics()
        finally:
            # Diagnostic files may include FE runtime logs from earlier requests.
            # Keep the run password out of any files returned to the notebook.
            secret = self._reader_password.encode('utf-8')
            for path in self.output_dir.rglob('*'):
                if path.is_file():
                    content = path.read_bytes()
                    if secret in content:
                        path.write_bytes(content.replace(secret, b'[REDACTED]'))

    def cleanup(self):
        if not self.live:
            return self._skip('cleanup')
        errors = []
        if self._reader_created:
            try:
                self._admin_query("DROP USER %s@'%%'", (self.reader_user,))
                self._reader_created = False
            except Exception:
                errors.append('The run-specific MCP reader could not be removed')
        try:
            base_cleanup = self.base.cleanup(stop_stack=False)
        except Exception as exc:
            base_cleanup = {'status': 'CLEANUP_INCOMPLETE', 'error': str(exc)}
            errors.append('Base resource cleanup did not complete')
        result = {'status': 'CLEANUP_INCOMPLETE' if errors else 'RUN_RESOURCES_STOPPED',
                  'base': base_cleanup, 'errors': errors, 'base_containers_stopped': False, 'volumes_deleted': False}
        self._record('cleanup', result)
        if errors:
            raise RuntimeError('Cleanup did not complete; see cleanup.json for the run')
        return result
