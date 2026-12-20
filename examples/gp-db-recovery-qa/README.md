# Database recovery witness

This disposable QA app writes durable markers through PostgreSQL 16 or MySQL
8.4. Use two consumers on one Backing Service so a recovery test can distinguish
the database being restored from a database whose writes must survive. Keep the
fixture endpoints on a private QA network. The local Compose stack has
disposable credentials and binds its application ports to loopback.

## Run on a Groundplane QA host

Build the consumer image from the repository root.

```sh
bash examples/gp-db-recovery-qa/build.sh
```

1. Make the image available to the disposable QA Agent using its normal image
   workflow. Deploy one consumer per database, called `app` and `reporting`.
   Give each its own credential-owning connection to the same Backing Service.
2. Set `DB_ENGINE` to `postgres` or `mysql`. Map `DB_HOST`, `DB_PORT`, `DB_NAME`,
   `DB_USER`, and protected `DB_PASSWORD` from that consumer's connection.
   The app exposes port 8080. For a container health check, use
   `CMD /gp-db-recovery-qa -health`, which checks the local HTTP process.
3. Before taking a recovery point, initialize the marker table once in each
   running consumer with `docker exec <consumer-container> /gp-db-recovery-qa
   -initialize` on the disposable Agent. Use the consumer's ordinary credentials.
   Run both consumers through the same Backing Service endpoint mode being
   qualified. Reach each HTTP service over a private route.

Use the ordinary Groundplane demo as an independent application traffic
witness. This fixture checks the database data path in addition to the health
of each HTTP process. It opens a fresh database connection per request so
readback observes the current endpoint. Every successful write response gives
the database and primary observed within the marker's SQL transaction. The app
sends the response after commit. Retrying the same marker ID and value returns
the original value and the identity that served the retry. A different value
for that ID returns HTTP 409.

## Qualify a shared-database restore

Set `GP_DB_QA_APP` and `GP_DB_QA_REPORTING` to the two consumer base URLs. Use a
fresh database pair for each test so marker names are unique.

```sh
GP_DB_QA_WITNESS=examples/gp-db-recovery-qa/witness.py
GP_DB_QA_LOGDIR=$(mktemp -d .tmp/gp-db-recovery.XXXXXXXX)
python3 "$GP_DB_QA_WITNESS" inspect "$GP_DB_QA_APP" | tee "$GP_DB_QA_LOGDIR/app-before.json"
python3 "$GP_DB_QA_WITNESS" inspect "$GP_DB_QA_REPORTING" | tee "$GP_DB_QA_LOGDIR/reporting-before.json"
GP_DB_QA_OLD_PRIMARY=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["primary"])' "$GP_DB_QA_LOGDIR/app-before.json")
python3 "$GP_DB_QA_WITNESS" seed "$GP_DB_QA_APP" restore-point-marker
```

Record the reported primary identity. Both consumers should see different
database names on that same primary. Take and verify an `app` recovery point,
then write a marker that the restored point should exclude. Start both write
streams on the same witness machine after the point is verified.

```sh
python3 "$GP_DB_QA_WITNESS" seed "$GP_DB_QA_APP" after-backup-marker
python3 "$GP_DB_QA_WITNESS" watch "$GP_DB_QA_APP" \
  --prefix app --seconds 180 --log "$GP_DB_QA_LOGDIR/app-writes.jsonl" &
GP_DB_QA_APP_WATCH=$!
python3 "$GP_DB_QA_WITNESS" watch "$GP_DB_QA_REPORTING" \
  --prefix reporting --seconds 180 --log "$GP_DB_QA_LOGDIR/reporting-writes.jsonl" &
GP_DB_QA_REPORTING_WATCH=$!
```

Wait for successful writes, then record the cutover start and finish as Unix
seconds on the witness machine. Perform the restore through Groundplane while
the stream is running. It retries an unacknowledged write using the same marker
ID and records failed attempts. Wait for both streams to acknowledge writes sent
after cutover and let their processes finish. Use the same cutover window for
both verifications. Set `GP_DB_QA_MAX_ACK_GAP_SECONDS` to the approved maximum
acknowledgement gap in seconds before running the verifications.

```sh
wait "$GP_DB_QA_APP_WATCH"
wait "$GP_DB_QA_REPORTING_WATCH"
python3 "$GP_DB_QA_WITNESS" verify "$GP_DB_QA_APP" \
  --present restore-point-marker --absent after-backup-marker \
  --ack-log "$GP_DB_QA_LOGDIR/app-writes.jsonl" --min-acks 5 --rewind-acknowledged \
  --cover-window "$GP_DB_QA_CUTOVER_START" "$GP_DB_QA_CUTOVER_END" \
  --max-ack-gap-seconds "$GP_DB_QA_MAX_ACK_GAP_SECONDS" \
  --same-primary-as "$GP_DB_QA_REPORTING" \
  --different-primary-from "$GP_DB_QA_OLD_PRIMARY"
python3 "$GP_DB_QA_WITNESS" verify "$GP_DB_QA_REPORTING" \
  --ack-log "$GP_DB_QA_LOGDIR/reporting-writes.jsonl" --min-acks 5 \
  --same-primary-as "$GP_DB_QA_APP" \
  --different-primary-from "$GP_DB_QA_OLD_PRIMARY" \
  --cover-window "$GP_DB_QA_CUTOVER_START" "$GP_DB_QA_CUTOVER_END" \
  --max-ack-gap-seconds "$GP_DB_QA_MAX_ACK_GAP_SECONDS"
```

For a replacement restore, the app verifier expects old-primary writes after
the recovery point to be absent and replacement-primary writes to be present.
Use `--rewind-acknowledged` only on the restored database's stream, which must
start after the point is verified. Reporting retains every acknowledged write.
For a planned upgrade, verify both streams with full readback and omit
`--rewind-acknowledged`. For an in-place maintenance restore, verify the app's
selected-point marker and later marker without the replacement identity or ack
rewind options. Verify the reporting writes and interruption separately.

Both replacement streams must have writes acknowledged on the previous primary
before cutover and writes sent to the serving primary after cutover. For an
overlapping request the transaction's reported primary decides whether its data
should survive the restore. The acknowledgement gap includes the witness's
sampling interval. `--max-ack-gap-seconds` fails verification when the gap
exceeds the approved budget. Without `--cover-window`, it checks the full
acknowledgement log. Keep the Groundplane Task, approved runtime
readback, cutover window, and witness files together. Use separate original and
replacement runtime probes to verify fencing of existing database sessions.

## Verify a held predecessor session

Run this opt-in check for each consumer on the disposable QA Agent. Use a
fresh marker ID for each database and keep the regular write streams running.
Start one interactive command per consumer. The process uses the consumer’s
existing database settings and does not print credentials.

```sh
set -o pipefail
docker exec -i <app-consumer-container> /gp-db-recovery-qa \
  -hold-marker hold-fence-app -hold-timeout 20m \
  | tee "$GP_DB_QA_LOGDIR/app-held-session.jsonl"
```

Use the reporting consumer container and `hold-fence-reporting` in its second
terminal. Wait for `ready` from both. Each event reports the database, primary,
and backend session ID. Confirm that both sessions reached the previous
primary. Each holds an uncommitted insert on a single SQL connection. An
existing marker ID makes the probe fail before readiness.

Carry out the approved cutover and record the Groundplane Task’s durable
predecessor fence. After that fence, enter `check-after-fence` followed by
Enter in each terminal. The witness attempts `COMMIT` once on the same
connection and records the attempt and result. Close stdin or interrupt the
probe to abandon the transaction. An abandoned or expired probe supplies no
fence evidence.

`server_shutdown` and `connection_lost` show that the held session did not
receive a commit acknowledgment. `committed` fails the fence check.
`inconclusive` requires investigation. A dropped connection can hide a commit
result, so pair the session logs with the durable fence receipt and readback.
Write and read back fresh markers through the unchanged consumer URLs. Verify
that both connections reach the replacement and that the held markers are
absent.

```sh
python3 "$GP_DB_QA_WITNESS" seed "$GP_DB_QA_APP" after-fence-app
python3 "$GP_DB_QA_WITNESS" seed "$GP_DB_QA_REPORTING" after-fence-reporting
python3 "$GP_DB_QA_WITNESS" verify "$GP_DB_QA_APP" \
  --present after-fence-app --absent hold-fence-app \
  --same-primary-as "$GP_DB_QA_REPORTING" \
  --different-primary-from "$GP_DB_QA_OLD_PRIMARY"
python3 "$GP_DB_QA_WITNESS" verify "$GP_DB_QA_REPORTING" \
  --present after-fence-reporting --absent hold-fence-reporting \
  --same-primary-as "$GP_DB_QA_APP" \
  --different-primary-from "$GP_DB_QA_OLD_PRIMARY"
```

Record the unchanged database hostname and port, the previous and replacement
runtime identities, and the times of the fence and commit attempts. An absent
marker on the replacement alone cannot show whether it was committed on the
retired instance. If the commit outcome could predate the proven fence, treat
it as unresolved and inspect retained storage only in a fenced, disposable QA
environment. Keep the two held-session logs with the write-stream and runtime
evidence.

## Smoke-check locally

This stack checks the app and witness on both database engines. Real Backing
Service qualification requires the Groundplane operator flow above.

```sh
gp_db_qa_compose() {
  docker compose -f examples/gp-db-recovery-qa/compose.yaml "$@"
}
gp_db_qa_compose up -d --wait postgres mysql
bash examples/gp-db-recovery-qa/build.sh
for gp_db_qa_service in postgres-app postgres-reporting mysql-app mysql-reporting; do
  gp_db_qa_compose run --rm "$gp_db_qa_service" -initialize
done
gp_db_qa_compose up -d postgres-app postgres-reporting mysql-app mysql-reporting

GP_DB_QA_WITNESS=examples/gp-db-recovery-qa/witness.py
python3 "$GP_DB_QA_WITNESS" seed http://127.0.0.1:18080 pg-marker
python3 "$GP_DB_QA_WITNESS" verify http://127.0.0.1:18080 \
  --present pg-marker --absent pg-unused --same-primary-as http://127.0.0.1:18081
python3 "$GP_DB_QA_WITNESS" seed http://127.0.0.1:18082 mysql-marker
python3 "$GP_DB_QA_WITNESS" verify http://127.0.0.1:18082 \
  --present mysql-marker --absent mysql-unused --same-primary-as http://127.0.0.1:18083
```

Afterward, run `gp_db_qa_compose down --volumes` to delete this stack's
disposable databases.
