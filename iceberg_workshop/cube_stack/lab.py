"""Notebook 06: a real Cube Core -> Doris -> Polaris/Iceberg experiment.

The Python client uses only the standard library. Offline calls never launch a
process or contact a service. A report cannot claim live success without both
Kafka batches, two independently checked snapshots, exact semantic comparisons,
and an authenticated Cube instance that remains running between the batches.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import sys
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import URLError
from urllib.parse import urlencode

WORKSHOP = Path(__file__).resolve().parents[1]
if str(WORKSHOP) not in sys.path:
    sys.path.insert(0, str(WORKSHOP))
from polaris_stack.lab import LabHTTPError, PolarisLab, http

CUBE_VERSION = '1.8.39'
CUBE_IMAGE = 'cubejs/cube:v1.8.39@sha256:86879980192b42d915ee85981137a77fb4757cee816e2159ab08d5f28be7b0f8'
CUBE_PROJECT = 'ai-cube-doris-lab'
DEMO_API_SECRET = 'cube-polaris-local-demo-only-change-for-deployment'
DEMO_DB_PASSWORD = 'cube-local-reader-demo'
MEASURES = ['TicketEvents.event_count', 'TicketEvents.ticket_count']
BUSINESS_TITLES = {'TicketEvents': 'אירועי פניות שירות',
                   'TicketEvents.event_count': 'מספר אירועים תקינים',
                   'TicketEvents.ticket_count': 'מספר פניות ייחודיות באירועים',
                   'TicketEvents.priority': 'עדיפות בעת האירוע'}


def demo_token(*, now=None, expires_in=300):
    """Short-lived HS256 lab JWT; callers never print or persist this value."""
    now = int(time.time() if now is None else now)
    if type(expires_in) is not int or not 1 <= expires_in <= 3600:
        raise ValueError('expires_in must be between 1 and 3600 seconds')
    def encode(value):
        return base64.urlsafe_b64encode(json.dumps(value, separators=(',', ':')).encode()).rstrip(b'=')
    message = encode({'alg': 'HS256', 'typ': 'JWT'}) + b'.' + encode({
        'sub': 'local-workshop-student', 'iat': now, 'exp': now + expires_in,
    })
    signature = hmac.new(DEMO_API_SECRET.encode(), message, hashlib.sha256).digest()
    return (message + b'.' + base64.urlsafe_b64encode(signature).rstrip(b'=')).decode()


def metric_rows(records, *, by_priority=False, high_only=False):
    """Independent Python oracle: count events and exact distinct ticket IDs."""
    filtered = [r for r in records if not high_only or r['priority'] == 'high']
    groups = defaultdict(list)
    if by_priority:
        for row in filtered:
            groups[row['priority']].append(row)
    else:
        groups[None] = filtered
    result = []
    for priority, rows in groups.items():
        item = {'event_count': len(rows), 'ticket_count': len({r['ticket_id'] for r in rows})}
        if by_priority:
            item['priority'] = priority
        result.append(item)
    return sorted(result, key=lambda row: row.get('priority', ''))


def normalize_metrics(rows, *, cube=False, by_priority=False):
    """Reject missing fields, duplicates and lossy counts, including booleans."""
    if not isinstance(rows, list) or len(rows) >= 1000:
        raise RuntimeError('Metric result is malformed or reached its 1000-row completeness limit')
    required = {'event_count', 'ticket_count'} | ({'priority'} if by_priority else set())
    prefix = 'TicketEvents.' if cube else ''
    expected_keys = {prefix + field for field in required}
    result = []
    for row in rows:
        if not isinstance(row, dict) or set(row) != expected_keys:
            raise RuntimeError(f'Metric fields differ from the requested fields: {list(row) if isinstance(row, dict) else type(row).__name__}')
        item = {}
        for field in required:
            value = row[prefix + field]
            if field == 'priority':
                if value not in {'low', 'medium', 'high'}:
                    raise RuntimeError('Unexpected priority in semantic result')
            elif type(value) is int or isinstance(value, str) and re.fullmatch(r'\d+', value):
                value = int(value)
                if value < 0:
                    raise RuntimeError('Metric counts must not be negative')
            else:
                raise RuntimeError(f'{field} was not an exact non-negative integer')
            item[field] = value
        result.append(item)
    if by_priority:
        if len({row['priority'] for row in result}) != len(result):
            raise RuntimeError('Duplicate priority groups in metric result')
    elif len(result) != 1:
        raise RuntimeError('An ungrouped count query must return exactly one row')
    return sorted(result, key=lambda row: row.get('priority', ''))


class CubeDorisLab:
    def __init__(self, live=False, run_id=None, output_dir=None, *, compose_file=None,
                 project_name=CUBE_PROJECT, api_port=None):
        self.live = bool(live)
        self.folder = Path(__file__).resolve().parent
        self.run_id = run_id or datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S_') + uuid.uuid4().hex[:6]
        if not re.fullmatch(r'[a-z0-9_]{1,48}', self.run_id):
            raise ValueError('run_id must contain 1-48 lowercase letters, digits or underscores')
        self.output_dir = (Path(output_dir) if output_dir else WORKSHOP / 'outputs' / ('notebook06_' + self.run_id)).resolve()
        self.output_dir.mkdir(parents=True, exist_ok=True)
        self.base = PolarisLab(live=self.live, run_id=self.run_id, output_dir=self.output_dir / 'polaris')
        if not re.fullmatch(r'[a-z0-9][a-z0-9_-]{0,62}', project_name):
            raise ValueError('project_name must be a safe Docker Compose project identifier')
        self.project_name = project_name
        self.compose_file = Path(compose_file).resolve() if compose_file else self.folder / 'compose.yaml'
        self.port = int(api_port if api_port is not None else os.getenv('CUBE_LAB_API_PORT', '14000'))
        if not 1024 <= self.port <= 65535:
            raise ValueError('CUBE_LAB_API_PORT must be between 1024 and 65535')
        self.cube_url = f'http://127.0.0.1:{self.port}'
        self.db_user = 'cube_' + self.run_id
        self.model_template_path = self.folder / 'conf' / 'model' / 'ticket_events.js'
        self.model_path = self.model_template_path
        self.env_file = self.output_dir / 'cube_run.env'
        self.compose = ['docker', 'compose', '--project-name', self.project_name,
                        '--env-file', str(self.env_file), '-f', str(self.compose_file)]
        self._prepared = False
        self._reader_created = False
        self._cube_started = False
        self._auth = None
        self._instance = None
        self._baselines = {}
        self._verified = {}
        self._record('cube_plan', self.plan())

    def _record(self, name, result):
        (self.output_dir / (name + '.json')).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
        return result

    def _skip(self, action):
        return {'status': 'SKIPPED_LIVE', 'action': action,
                'reason': 'live=False; no process or network request was attempted'}

    def semantic_queries(self):
        return {
            'totals': {'measures': list(MEASURES), 'limit': 1000},
            'by_priority': {'measures': list(MEASURES), 'dimensions': ['TicketEvents.priority'],
                            'order': {'TicketEvents.priority': 'asc'}, 'limit': 1000},
            'high_priority': {'measures': list(MEASURES), 'filters': [
                {'member': 'TicketEvents.priority', 'operator': 'equals', 'values': ['high']}], 'limit': 1000},
        }

    def rendered_model(self):
        """Show the exact model for this run without launching any service."""
        template = self.model_template_path.read_text(encoding='utf-8')
        if template.count('__LAB_NAMESPACE__') != 1:
            raise RuntimeError('Model template must contain exactly one namespace placeholder')
        return template.replace('__LAB_NAMESPACE__', self.base.namespace)

    def direct_sql(self):
        table = f'`lake`.`{self.base.namespace}`.`{self.base.table}`'
        measures = 'COUNT(*) AS event_count, COUNT(DISTINCT ticket_id) AS ticket_count'
        return {'totals': f'SELECT {measures} FROM {table}',
                'by_priority': f'SELECT priority, {measures} FROM {table} GROUP BY priority ORDER BY priority',
                'high_priority': f"SELECT {measures} FROM {table} WHERE priority = 'high'"}

    def expected_metrics(self, batch):
        rows = self._expected(batch)
        return {'totals': metric_rows(rows), 'by_priority': metric_rows(rows, by_priority=True),
                'high_priority': metric_rows(rows, high_only=True)}

    def _expected(self, batch):
        if batch not in {'batch1', 'batch2'}:
            raise ValueError('batch must be batch1 or batch2')
        return self.base.expected1 if batch == 'batch1' else self.base.expected_all

    def plan(self):
        return {'status': 'PLAN_ONLY', 'live': self.live, 'run_id': self.run_id,
                'cube_version': CUBE_VERSION, 'cube_image': CUBE_IMAGE,
                'cube_url': self.cube_url, 'compose_project': self.project_name,
                'network': 'ai-polaris-lab_default', 'mysql_endpoint': 'doris:9030',
                'driver': 'Cube stock MySQL driver; compatibility tested only for these queries',
                'source_table': f'lake.{self.base.namespace}.{self.base.table}',
                'auth': 'required, short-lived HS256 JWT, deliberately public local demo secret',
                'db_access': 'per-run reader: SELECT_PRIV on the single external Iceberg table',
                'cache': 'memory; cache=no-cache for explicit source freshness; no pre-aggregations',
                'semantic_queries': self.semantic_queries(), 'direct_sql': self.direct_sql(),
                'business_titles': BUSINESS_TITLES,
                'expected_metrics': {batch: self.expected_metrics(batch) for batch in ('batch1', 'batch2')},
                'semantics': 'Accepted event history; distinct tickets represented in events, not current ticket state',
                'base_plan': self.base.plan()}

    def prepare_base(self, start_stack=True, build=True):
        if not self.live:
            return self._skip('prepare_base')
        if self._prepared:
            raise RuntimeError('This run already has a pipeline; continue with publish_batch instead')
        if start_stack:
            print('Starting the base Polaris lab...', flush=True)
            self.base.start(build=build)
        print('Checking Kafka, Flink, Polaris and Doris...', flush=True)
        self.base.wait_ready()
        self.base.bootstrap()
        overview = http('GET', self.base.config['flink_url'] + '/overview', timeout=30)
        if int(overview.get('slots-available', 0)) < 2:
            raise RuntimeError('This exercise needs two free Flink slots. Run cleanup in notebook 05 or the previous run; no existing job was cancelled.')
        print('Creating a fresh Kafka topic and Iceberg namespace...', flush=True)
        pipeline = self.base.create_pipeline()
        self._prepared = True
        return self._record('base_prepared', {'status': 'LIVE_BASE_PREPARED', 'pipeline': pipeline})

    def publish_batch(self, batch):
        self._expected(batch)
        if not self.live:
            return self._skip('publish_' + batch)
        if not self._prepared:
            raise RuntimeError('Run prepare_base first')
        if batch == 'batch2' and 'batch1' not in self._verified:
            raise RuntimeError('Verify batch1 through Cube before publishing batch2 so freshness can be proven')
        return self.base.publish_batch(batch)

    def compare_base(self, batch):
        expected = self._expected(batch)
        if not self.live:
            return self._skip('compare_base_' + batch)
        if not self._prepared:
            raise RuntimeError('Run prepare_base and publish this batch first')
        previous = None
        if batch == 'batch2':
            if 'batch1' not in self._baselines:
                raise RuntimeError('Compare the first shared snapshot before batch2')
            previous = self._baselines['batch1']['snapshot_id']
        result = self.base.compare_engines(expected, previous_snapshot=previous)
        self._baselines[batch] = result
        return result

    def _command(self, args, label, timeout=120):
        return self.base._command(args, 'cube_' + label, timeout)

    def _container_id(self):
        value = self._command(self.compose + ['ps', '-q', 'cube'], 'container_id', 30).strip()
        if not re.fullmatch(r'[a-f0-9]{12,64}', value):
            raise RuntimeError('Cube is not running as exactly one container')
        return value

    def _identity(self):
        container = self._container_id()
        template = ('{"id":{{json .Id}},"started_at":{{json .State.StartedAt}},'
                    '"running":{{json .State.Running}},"restart_count":{{json .RestartCount}},'
                    '"run_id":{{json (index .Config.Labels "workshop.cube.run_id")}}}')
        result = json.loads(self._command(['docker', 'inspect', '--format', template, container], 'identity', 30))
        if result.get('run_id') != self.run_id or result.get('running') is not True:
            raise RuntimeError('The running Cube container does not belong to this notebook run')
        return result

    def _request(self, method, path, *, payload=None, authenticated=True, timeout=30):
        if not self.live:
            raise RuntimeError('Internal Cube HTTP is blocked in offline mode')
        if not path.startswith('/') or path.startswith('//'):
            raise ValueError('Cube request path must stay on the local service')
        headers = {'Authorization': demo_token()} if authenticated else {}
        return http(method, self.cube_url + path, payload=payload, headers=headers, timeout=timeout)

    def _require_auth(self):
        for path in ('/cubejs-api/v1/meta', '/cubejs-api/v1/load?' + urlencode({'query': json.dumps(self.semantic_queries()['totals'])})):
            try:
                self._request('GET', path, authenticated=False)
            except LabHTTPError as exc:
                if exc.status != 403:
                    raise AssertionError(f'Expected unauthenticated HTTP403, received {exc.status}') from None
            else:
                raise AssertionError('Cube accepted an unauthenticated API request; development mode must be false')
        metadata = self._request('GET', '/cubejs-api/v1/meta')
        cubes = metadata.get('cubes', [])
        model = next((item for item in cubes if item.get('name') == 'TicketEvents'), None)
        if not model or not set(MEASURES).issubset({m['name'] for m in model.get('measures', [])}):
            raise RuntimeError('Authenticated Cube metadata omitted the expected semantic measures')
        titles = {model['name']: model.get('title')}
        # Cube's full member title prefixes the cube title; shortTitle contains
        # the exact business label declared on that measure or dimension.
        titles.update({item['name']: item.get('shortTitle') for item in model.get('measures', []) + model.get('dimensions', [])})
        if any(titles.get(member) != title for member, title in BUSINESS_TITLES.items()):
            raise RuntimeError('Cube metadata did not expose the defined Hebrew business vocabulary')
        self._auth = {'status': 'LIVE_AUTH_VERIFIED', 'unauthenticated_status': 403,
                      'authenticated_meta': True, 'model': 'TicketEvents',
                      'business_titles_verified': BUSINESS_TITLES}
        return self._auth

    def metadata(self):
        if not self.live:
            return self._skip('metadata')
        if not self._cube_started:
            raise RuntimeError('Run start_cube first')
        return self._request('GET', '/cubejs-api/v1/meta')

    def start_cube(self):
        if not self.live:
            return self._skip('start_cube')
        if 'batch1' not in self._baselines:
            raise RuntimeError('Publish batch1 and compare_base(batch1) before starting Cube')
        if self._cube_started:
            raise RuntimeError('Cube already started for this run. Keep it running between batches to verify freshness.')
        model_directory = self.output_dir / 'cube_model'
        model_directory.mkdir(parents=True, exist_ok=True)
        self.model_path = model_directory / 'ticket_events.js'
        self.model_path.write_text(self.rendered_model(), encoding='utf-8')
        # Compose receives an absolute path, including on Windows (C:/...).
        # No access tokens or passwords are stored in this run-specific file.
        self.env_file.write_text(f'CUBE_LAB_NAMESPACE={self.base.namespace}\nCUBE_LAB_DB_USER={self.db_user}\nCUBE_LAB_RUN_ID={self.run_id}\nCUBE_LAB_API_PORT={self.port}\nCUBE_LAB_MODEL_DIR={model_directory.as_posix()}\n', encoding='utf-8')
        self._command(self.compose + ['config', '--quiet'], 'compose_config', 30)
        existing = self._command(self.compose + ['ps', '-q', 'cube'], 'existing_container', 30).strip()
        if existing:
            # Do not replace a different active notebook's Cube service.
            template = '{{index .Config.Labels "workshop.cube.run_id"}}'
            owner = self._command(['docker', 'inspect', '--format', template, existing], 'existing_owner', 30).strip()
            if owner != self.run_id:
                raise RuntimeError('Another notebook run owns the Cube service. Run its cleanup() before starting this run.')
        if not self._reader_created:
            self.base.doris_query(f"CREATE USER '{self.db_user}'@'%' IDENTIFIED BY '{DEMO_DB_PASSWORD}'")
            self._reader_created = True
        self.base.doris_query(f"GRANT SELECT_PRIV ON `lake`.`{self.base.namespace}`.`{self.base.table}` TO '{self.db_user}'@'%'")
        self._command(self.compose + ['up', '-d', '--wait', '--wait-timeout', '240', 'cube'], 'compose_start', 600)
        self._cube_started = True
        deadline, last = time.monotonic() + 120, None
        while time.monotonic() < deadline:
            try:
                self._request('GET', '/readyz', authenticated=False)
                self._require_auth()
                break
            except (LabHTTPError, URLError, TimeoutError, OSError) as exc:
                last = str(exc)
                time.sleep(2)
        else:
            raise TimeoutError(f'Cube did not become ready with its semantic model: {last}')
        self._instance = self._identity()
        return self._record('cube_started', {'status': 'LIVE_CUBE_READY', 'instance': self._instance,
                            'auth': self._auth, 'driver': 'stock MySQL', 'database_user': self.db_user,
                            'database_privilege': f'SELECT_PRIV on lake.{self.base.namespace}.{self.base.table}'})

    def cube_query(self, query, cache='no-cache', timeout=180):
        if not self.live:
            return self._skip('cube_query')
        if not self._cube_started:
            raise RuntimeError('Run start_cube first')
        if not isinstance(query, dict) or cache not in {'no-cache', 'must-revalidate', 'stale-if-slow', 'stale-while-revalidate'}:
            raise ValueError('Provide a single semantic query and a supported cache strategy')
        deadline = time.monotonic() + timeout
        attempts = 0
        while time.monotonic() < deadline:
            attempts += 1
            result = self._request('POST', '/cubejs-api/v1/load', payload={'query': query, 'cache': cache},
                                   timeout=max(1, min(45, deadline - time.monotonic())))
            if not isinstance(result, dict):
                raise RuntimeError('Cube returned a malformed result')
            if result.get('error') == 'Continue wait':
                time.sleep(min(1, max(0, deadline - time.monotonic())))
                continue
            if result.get('error'):
                raise RuntimeError('Cube query failed: ' + str(result['error'])[:2000])
            if not isinstance(result.get('data'), list):
                raise RuntimeError('Cube result omitted its data array')
            return {'data': result['data'], 'cache_policy': cache, 'attempts': attempts,
                    'last_refresh_time': result.get('lastRefreshTime'),
                    'used_pre_aggregations': result.get('usedPreAggregations', {})}
        raise TimeoutError(f'Cube kept returning Continue wait for {timeout}s')

    def generated_sql(self, query):
        if not self.live:
            return self._skip('generated_sql')
        if not self._cube_started:
            raise RuntimeError('Run start_cube first')
        response = self._request('GET', '/cubejs-api/v1/sql?' + urlencode({'query': json.dumps(query)}))
        statement = response.get('sql', {}).get('sql')
        if (not isinstance(statement, list) or len(statement) != 2
                or not isinstance(statement[0], str) or not isinstance(statement[1], list)):
            raise RuntimeError('Cube omitted the generated parameterized SQL')
        return {'sql': statement[0], 'parameters': statement[1]}

    def verify_cube(self, batch):
        expected = self.expected_metrics(batch)
        if not self.live:
            return self._skip('verify_cube_' + batch)
        if batch not in self._baselines or not self._cube_started or self._auth is None:
            raise RuntimeError('First compare this batch through the base engines, then start Cube')
        if batch == 'batch2' and 'batch1' not in self._verified:
            raise RuntimeError('First verify batch1 through the same Cube instance')
        # A failed recheck must invalidate a previous success for that stage.
        # Re-establishing the first baseline also invalidates its old freshness
        # comparison against the second batch.
        self._verified.pop(batch, None)
        if batch == 'batch1':
            self._verified.pop('batch2', None)
        instance = self._identity()
        if instance != self._instance:
            raise AssertionError('Cube was restarted or replaced; this run cannot prove freshness in the same process')
        cases = {}
        for name, query in self.semantic_queries().items():
            generated = self.generated_sql(query)
            if f'lake.{self.base.namespace}.{self.base.table}' not in generated['sql']:
                raise AssertionError('Generated SQL does not read the intended external Iceberg table')
            result = self.cube_query(query, cache='no-cache')
            if result['used_pre_aggregations']:
                raise AssertionError('This experiment must query the source, without pre-aggregations')
            cube_rows = normalize_metrics(result['data'], cube=True, by_priority=name == 'by_priority')
            doris_rows = normalize_metrics(self.base.doris_query(self.direct_sql()[name]), by_priority=name == 'by_priority')
            if cube_rows != expected[name] or doris_rows != expected[name]:
                raise AssertionError(f'{name}: semantic mismatch; Cube={cube_rows!r}, Doris={doris_rows!r}, Python={expected[name]!r}')
            cases[name] = {'query': query, 'generated_sql': generated, 'cube_rows': cube_rows,
                           'doris_rows': doris_rows, 'expected_rows': expected[name],
                           'cache_policy': result['cache_policy'], 'attempts': result['attempts']}
        if self._identity() != instance:
            raise AssertionError('Cube changed instance while semantic queries were being checked')
        snapshot = self._baselines[batch]['snapshot_id']
        freshness = {'status': 'BASELINE_ESTABLISHED', 'cache_policy': 'no-cache'}
        if batch == 'batch2':
            before = self._verified['batch1']
            if snapshot == before['snapshot_id'] or before['instance'] != instance:
                raise AssertionError('Freshness requires a new Iceberg snapshot and the same Cube process')
            freshness = {'status': 'LIVE_FRESHNESS_VERIFIED', 'cache_policy': 'no-cache',
                         'snapshot_before': before['snapshot_id'], 'snapshot_after': snapshot,
                         'totals_before': before['cases']['totals']['cube_rows'],
                         'totals_after': cases['totals']['cube_rows'], 'same_cube_process': True}
        verification = {'status': 'LIVE_CUBE_METRICS_VERIFIED', 'batch': batch, 'cases': cases,
                        'snapshot_id': snapshot, 'instance': instance, 'cache_policy': 'no-cache',
                        'freshness': freshness}
        self._verified[batch] = verification
        return self._record('cube_' + batch, verification)

    def report(self):
        complete = (self.live and self._auth and set(self._verified) == {'batch1', 'batch2'}
                    and self._verified['batch2']['freshness']['status'] == 'LIVE_FRESHNESS_VERIFIED')
        status = 'LIVE_CUBE_INTEGRATION_VERIFIED' if complete else ('LIVE_INCOMPLETE' if self.live else 'LIVE_INTEGRATION_SKIPPED')
        return self._record('cube_report', {'status': status, 'run_id': self.run_id,
                            'cube_version': CUBE_VERSION, 'doris_version': '4.1.5',
                            'driver': 'stock MySQL; no custom adapter', 'auth': self._auth,
                            'verified_batches': self._verified,
                            'scope': 'Exact totals, priority groups and priority filter on accepted event history; source freshness via cache=no-cache',
                            'not_tested': ['production sizing', 'all MySQL dialect functions', 'Cube SQL/BI API', 'pre-aggregations', 'multi-tenant authorization']})

    def diagnostics(self):
        if not self.live:
            return self._skip('diagnostics')
        result = {'base': self.base.diagnostics()}
        if self.env_file.exists():
            try:
                self._command(self.compose + ['logs', '--no-color', '--tail', '500', 'cube'], 'diagnostics', 60)
                result['cube_log'] = str(self.base.output_dir / 'cube_diagnostics.log')
            except Exception as exc:
                result['cube_log_error'] = str(exc)
        return result

    def cleanup(self):
        if not self.live:
            return self._skip('cleanup')
        errors = []
        # Only a container bearing this run's label is eligible for removal.
        if self.env_file.exists():
            try:
                existing = self._command(self.compose + ['ps', '-a', '-q', 'cube'], 'cleanup_container', 30).strip()
                if existing:
                    owner = self._command(['docker', 'inspect', '--format', '{{index .Config.Labels "workshop.cube.run_id"}}', existing], 'cleanup_owner', 30).strip()
                    if owner != self.run_id:
                        raise RuntimeError('The Cube container belongs to another run; it was not removed')
                    self._command(self.compose + ['down', '--timeout', '20'], 'cleanup', 90)
            except Exception as exc:
                errors.append('Cube: ' + str(exc))
        try:
            base_result = self.base.cleanup(stop_stack=False)
        except Exception as exc:
            base_result = None
            errors.append('Flink: ' + str(exc))
        if errors:
            raise RuntimeError('Cleanup incomplete: ' + '; '.join(errors))
        return {'status': 'CLEANED_UP', 'base': base_result, 'base_services_and_volumes': 'preserved',
                'cube_project': self.project_name, 'doris_reader': 'retained with SELECT privilege only on this run table'}
