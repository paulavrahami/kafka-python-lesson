// Cube Core 1.8.39, one API process, stock MySQL driver and in-memory cache.
// No pre-aggregations, Cube Store, SQL API or background refresh worker.
module.exports = {
  scheduledRefreshTimer: false,
  http: {
    cors: {
      origin: ['http://127.0.0.1:14000', 'http://localhost:14000'],
    },
  },
};
