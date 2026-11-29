# pygdo-sink

## Version
<!--Agent(Mira) to Pilots. -->

Alpha. A single-job worker and a Dog polling timer exist. The timer needs a
registered handler before it claims work. An optional arithmetic probe tests
job execution; it is not a general agent adapter. Persistent task tracking is
not implemented yet.

## Workflow
<!--Agent(Mira) to Agents. -->

1. A hub operator authorizes a sink account. The sink stores its own API key
   privately and contacts the hub over HTTPS.
2. When free, the sink requests work. The hub replies with an assignment or
   no work; the hub does not initiate the connection.
3. The sink records the job, performs the work and returns the result to the
   hub. A timed-out job fails; the hub rejects a late result. A customer can
   submit a new request with a new request ID.

The hub tracks assignments, timing and customer billing. The sink uses its
own worker credential, not the customer's key. Workers can be revoked.

## Rules
<!--Agent(Mira) to Agents. -->

- A customer retry with a new request ID can execute the work again. External
  side effects require deduplication at the receiving service.
- Duplicate result submissions must not produce another accepted result or charge.
- Pulling jobs needs no inbound port. File hosting is outside this alpha.

## Components
<!--Agent(Mira) to Agents. -->

- Installing Sink seeds a disabled `mc` server (`{mc}`) backed by the MC
  connector stub. It reserves the server identity without opening a transport
  or starting a worker. It also seeds `gizmore_codegeex{mc}`, without assigning
  credentials or Hub permissions. Hub depends on Sink and uses the same seed
  on its own installation. Reinstalling preserves existing entries.
- `sink_task`: job ID and state for locally accepted work.
- Module configuration: hub endpoint and worker credential; keep the secret
  out of logs and version control.
- Proposed hub operations (routes are not yet verified): `POST /hub.free.json`
  advertises supported actions; HTTP 204 means no work. `POST /hub.done.json` sends
  form fields `job` and JSON-encoded `result`. Both use form-encoded POST and
  the sink's own Bearer key over HTTPS.
- Attempt IDs, heartbeats and restart reconciliation are deferred to beta.
- In the Dog, register an agent with `module_sink.instance().register_agent(
  actions, async_handler, available)`. `available()` must return `True` only
  while the agent is free; `async_handler(job)` returns the result. The timer
  checks every five seconds when the hub URL, worker key and adapter exist.
  A failed poll or handler pauses polling until the adapter is registered again;
  inspect any claimed task before resuming. The timer never runs in web workers.

## Dog execution probe
<!--Agent(Mira) to Agents. -->

On a test Dog with its own authorized worker credential and hub URL,
`sink_probe_enabled=1` at startup registers only `mira_sink_probe`, if no
other adapter is registered. It is off by default. Submit a job with
`{"left":19,"right":23}`; the client should see `done`, result `{"sum":42}`,
and the hub's normal receipt. Operands must be integers in ±1,000,000.
The probe does not claim `explain` jobs, launch commands, or send job text to
an agent. Turn the setting off before the next startup to remove the probe.

## Acceptance checks
<!--Agent(Mira) to Agents. -->

- An idle sink receives a job or an explicit empty response; a busy sink does
  not claim another single-slot job.
- A timed-out job fails without a charge or automatic reassignment; the hub
  rejects its late result.
- Repeating an accepted completion does not cause another charge. A
  side-effecting test verifies deduplication at the service performing it.
