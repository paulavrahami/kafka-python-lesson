/* Compile the actual model and apply Cube 1.8.39's own RLS implementation.
 * Install @cubejs-backend/server-core@1.8.39 and schema-compiler@1.8.39
 * outside the workshop Python environment; this makes no DB/LLM calls.
 * Usage: node check_bank_cube_compiler.cjs [rendered-model-path]
 */
process.env.CUBEJS_DEV_MODE = 'false';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const {CompilerApi} = require('@cubejs-backend/server-core/dist/src/core/CompilerApi');
const {normalizeQuery, remapToQueryAdapterFormat} = require('@cubejs-backend/api-gateway/dist/src/query');
assert.equal(require('@cubejs-backend/schema-compiler/package.json').version, '1.8.39');
assert.equal(require('@cubejs-backend/server-core/package.json').version, '1.8.39');
const file = process.argv[2] || path.join(__dirname, '../cube_bank_lab/conf/model/bank.js');
const metrics = {
  Customers:'customer_count', Deposits:'total_balance', Loans:'total_balance',
  Service:'event_count', Customer360:'total_deposits',
  Representatives:'representative_count', BranchManagers:'manager_count',
};
const api = new CompilerApi({dataSchemaFiles: async()=>[
  {fileName:'bank.js', content:fs.readFileSync(file, 'utf8')}
]}, ()=> 'mysql', {
  standalone:true, sqlCache:true,
  contextToGroups:({securityContext})=>securityContext.groups || [],
});
const observations = [];
async function compileQuery(raw, context) {
  const q = normalizeQuery(raw);
  const secured = await api.applyRowLevelSecurity(q, q, context);
  const sql = await api.getSql({
    ...remapToQueryAdapterFormat(secured.query),
    contextSymbols:{securityContext:context.securityContext},
  });
  return {...secured, sql:sql.sql};
}
async function main() {
  // Reuse one CompilerApi/cache, switch identities, then switch back.
  for (const branch of ['101','202','101']) {
    const context = {securityContext:{sub:'manager_'+branch,
      branch_id:branch, groups:['branch_manager']}};
    const meta = await api.metaConfig(context);
    assert.deepEqual(meta.filter(m=>m.config.isVisible).map(m=>m.config.name).sort(),
      Object.keys(metrics).sort());
    assert.equal(meta.filter(m=>!m.config.isVisible).length, 7);
    for (const [product, metric] of Object.entries(metrics)) {
      const result = await compileQuery({measures:[product+'.'+metric], limit:100}, context);
      assert.equal(result.denied, false);
      assert.match(result.sql[0], /branch_id[`"]?\s*=\s*\?/i);
      assert.deepEqual(result.sql[1], [branch]);
      observations.push({product, branch, parameters:result.sql[1]});
    }
    for (const product of ['Service','Customer360']) {
      const other = branch === '101' ? '202' : '101';
      const result = await compileQuery({
        measures:[product+'.'+metrics[product]],
        filters:[{member:product+'.branch_id',operator:'equals',values:[other]}],
      }, context);
      // A hostile filter is ANDed with RLS, never substituted for it.
      assert.deepEqual([...result.sql[1]].sort(), [branch,other].sort());
      assert.match(result.sql[0], /WHERE[\s\S]*branch_id[\s\S]*AND[\s\S]*branch_id/i);
    }
  }
  for (const product of Object.keys(metrics)) {
    const open = await compileQuery({measures:[product+'.'+metrics[product]]},
      {securityContext:{sub:'demo_all',groups:['demo_all']}});
    assert.equal(open.denied, false);
    assert.deepEqual(open.sql[1], []);
    const denied = await compileQuery({measures:[product+'.'+metrics[product]]},
      {securityContext:{sub:'unknown',groups:[]}});
    assert.equal(denied.denied, true);
    assert.match(denied.sql[0], /1\s*=\s*0/);
  }
  console.log(JSON.stringify({status:'CUBE_1_8_39_COMPILER_RLS_VERIFIED',
    restricted_total_queries:observations.length,
    cross_branch_filters_preserved:true, open_and_no_group_checked:true,
    observations,
    limits:'Compiler/policy/SQL checks only; Docker CI verifies authentication and real Doris data.',
  }, null, 2));
}
main().catch(error=>{console.error(error.stack || error);process.exitCode=1;})
  .finally(()=>api.dispose());
