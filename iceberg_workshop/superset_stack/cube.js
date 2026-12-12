// Same source model and driver as notebook 06, now with the SQL API enabled.
module.exports = {
  scheduledRefreshTimer: false,
  http: { cors: { origin: ['http://127.0.0.1:14001', 'http://localhost:14001'] } },
};
