// Cube Core: JWT verification uses its per-run CUBEJS_API_SECRET. No UI/login
// assertion or model-supplied argument can create a security context.
const restricted = process.env.BANK_RESTRICTED === 'true';
const branches = { manager_101: '101', manager_202: '202' };

module.exports = {
  scheduledRefreshTimer: false,
  jwt: { algorithms: ['HS256'] },
  extendContext: ({ securityContext }) => {
    const claims = securityContext || {};
    const expectedGroup = restricted ? 'branch_manager' : 'demo_all';
    if (!Array.isArray(claims.groups) || claims.groups.length !== 1 ||
        claims.groups[0] !== expectedGroup) {
      throw new Error('The authenticated principal has no permitted lab role');
    }
    if (restricted) {
      if (!Object.prototype.hasOwnProperty.call(branches, claims.sub) ||
          claims.branch_id !== branches[claims.sub]) {
        throw new Error('The authenticated principal has no matching branch scope');
      }
    } else if (claims.sub !== 'demo_all' || claims.branch_id !== undefined) {
      throw new Error('The open lab accepts only its own demonstration principal');
    }
    return { securityContext: claims };
  },
  contextToGroups: ({ securityContext }) => securityContext?.groups || [],
  // Only backend clients use this API. No wildcard CORS or public development UI.
  http: { cors: { origin: false } },
};
