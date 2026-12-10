# Upstream tracking

This fork tracks `agentjido/req_llm`. Its current upstream base is
`56a74261042f20f1ce638ff6c92ecf35eec8d0bf`.

The retained additions support an absolute provider-I/O cutoff across preparation,
transport waits and retries; cancellation when the request owner exits; typed total
timeout results; cleanup of owned WebSocket clients when their session owner exits;
and a request-scoped streaming
task-start callback for native framework context transfer. They do not add Aikido
or Ash dependencies, application configuration, an exporter or a new transport.

When updating, fetch upstream first and prefer its native facilities. Retain its
request runtime and OpenTelemetry handling. Keep private runtime deadline data
out of provider options, and test the timeout/owner-death/transport contracts.
Preserve published history and exact downstream pins. Review the remaining delta
for upstream contributions rather than treating this fork as a permanent API.
