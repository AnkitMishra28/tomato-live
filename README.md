# Tomato Live

A single-city dispatch API with a durable background queue, location search, signed mock payments and customer tracking. Start at **/docs**. The root redirects there. Health check at **/health** and schema at **/openapi.json**.

## Evaluation deployment

[Interactive API](https://tomato-live-production-4e69207d.up.railway.app/docs) · [Health check](https://tomato-live-production-4e69207d.up.railway.app/health)

### Hosted benchmark

[Railway benchmark #1](https://github.com/AnkitMishra28/tomato-live/actions/runs/51911075323) ran `python simulate.py 300` from GitHub Actions against the deployed API on 26 December 2026 at commit `7ed290d`. The simulator confirmed **300 of 300 deliveries in 18.93 seconds** with 100 moving riders, 370 location pings, zero stale offers and no duplicate winners or observed capacity violations. Cleanup finished at 18.94 seconds. The full workflow took 38 seconds.

The simulator starts timing before actor creation and checks the last confirmed delivery against a 120-second deadline. A Windows run against Railway missed that deadline with 219 deliveries confirmed. Client and network conditions varied. This short synthetic run does not establish sustained daily throughput or an official evaluation score.

Before the route and surge changes, one Railway test run delivered 300 simulated orders with 100 riders in 92.01 seconds. The simulator recorded 978 location pings, two stale offers and no duplicate winners or observed overloads. This is a single run on synthetic data. Earlier runs encountered a timeout and a dropped response. The separate smoke test passed with a real 30-second offer expiry and reassignment.

## Bonus features and demo

- **Two-order routes.** A rider accepts each offer separately. Two compatible READY orders from the same restaurant get a shared pickup and an ordered pair of drops. As that rider, call GET /api/riders/{id}/routes. The second ETA includes the first stop when both orders are awaiting pickup or both are in transit. The route is advisory and clears when either order finishes or is cancelled.
- **Surge-aware priority.** A restaurant with three or more jobs in the next 12 due jobs gets its oldest READY order considered first within its existing slots. This matters when a retry competes with newer orders for scarce rider capacity. Distance and capacity rules stay the same.
- **Rate limits.** Sliding 60-second windows per process allow 30 evaluation seeds per IP, 120 location updates per rider and 60 support questions per caller. A 429 response includes Retry-After in seconds.

Run `python test_bonus.py` locally to check the three features with synthetic data. For an isolated hosted evaluation, set BASE_URL to the HTTPS origin and WEBHOOK_SECRET to the evaluation signing value. Run `python test_bonus.py --live` to create two synthetic orders, check route order and customer isolation, and deliver both through the public API. The live demo does not flood the service or manipulate the database.

## Run on Windows

Use Python 3.12 with SQLite R*Tree. Run from this folder in PowerShell. Keep this terminal open.

```powershell
py -3.12 -m venv .venv
$py = ".\.venv\Scripts\python.exe"
& $py -m pip install -r requirements.txt
& $py verify.py
& $py test_recovery.py
& $py test_bonus.py
$env:JWT_SECRET = & $py -c "import secrets; print(secrets.token_hex(32))"
$env:WEBHOOK_SECRET = & $py -c "import secrets; print(secrets.token_hex(32))"
$env:ENABLE_EVAL = "true"
& $py -m uvicorn main:app --host 127.0.0.1 --port 8000
```

For a second terminal to sign local payments, generate the two secrets first and run the server and simulator from shells with the same environment, or use the Docker workflow below. Never commit credentials. The program reads process environment variables directly. See .env.example. DB_PATH defaults to tomato.db. JWT_SECRET must have at least 32 characters. ENABLE_EVAL defaults off.

## Docker Desktop and load tests

With dependencies installed as above, run in a single PowerShell window with Docker running. Use a fresh volume for each isolated trial.

```powershell
$py = ".\.venv\Scripts\python.exe"
$env:JWT_SECRET = & $py -c "import secrets; print(secrets.token_hex(32))"
$env:WEBHOOK_SECRET = & $py -c "import secrets; print(secrets.token_hex(32))"
$env:BASE_URL = "http://127.0.0.1:8001"
docker build -t tomato-live .
docker run -d --name tomato-test -p 127.0.0.1:8001:8000 -e JWT_SECRET -e WEBHOOK_SECRET -e ENABLE_EVAL=true -v tomato-test-data:/app/data tomato-live
Start-Sleep -Seconds 4
& $py smoke.py
Start-Sleep -Seconds 61
& $py simulate.py 300
```

verify.py launches two real server processes against a temporary database. It tests simultaneous creates and accepts, two offers for one remaining slot, payment tampering and replay, illegal transitions, cancellation, offline filtering, reassignment, SSE and support isolation. smoke.py exercises an actual 30-second timeout. simulate.py defaults to 200 orders and 100 moving riders. With 300, riders must finish trips to release capacity. The script bursts orders with a 120-second deadline, models five-second trips and asserts unique winners and capacity. Use synthetic data only. Waiting 61 seconds ages out inactive riders. Unfinished orders can still compete for new riders nearby. Use an isolated test database for reproducible runs. Never benchmark during judging.

## Test logins and request sequence

1. In Swagger, POST /api/eval/actors with the JSON below. Use a returned token in Authorize, changing it when switching roles. Tokens expire in 24 hours. All seed actors start at near. Riders count as online immediately. Only the three evaluation roles can be seeded.
2. As customer, POST /api/orders with a fresh Idempotency-Key and the second example, replacing the restaurant ID. Use the same key and payload for retries. Total and amount are positive integers in the same minor currency unit. If delivery_location is omitted, the destination defaults to the pickup point.
3. Sign the exact raw bytes of the third example using X-Signature as specified in the brief. See signed() in simulate.py. POST /api/payments/webhook without a JWT. The timestamp tolerance is 300 seconds. Replays return 409 without further effects. Payment sets paid=true and leaves PLACED until restaurant acceptance.
4. As the owning restaurant, POST /api/orders/{id}/status with {"status":"ACCEPTED"}, then {"status":"READY"}. Customers may cancel PLACED orders. Restaurant or admin may cancel until pickup. Refund settlement is out of scope.
5. As rider, POST /api/riders/{id}/location with {"lat":19.07,"lng":72.88} every five seconds. GET /api/riders/{id}/offers then POST /api/riders/{id}/offers/{offerId}/accept without a body. Use the assigned rider for PICKED_UP and DELIVERED through the status endpoint.
6. As customer, GET /api/orders/{id} or stream GET /api/orders/{id}/track with Authorization: Bearer TOKEN using curl -N or streaming fetch. POST /api/support/ask with {"order_id":"ORDER","question":"Why is it late?"}. Try "Where is my order?" too.
7. For trusted operators only, run python main.py privately in the server environment to mint an admin token. GET /api/admin/delays returns up to 200 open orders with operational categories. Checkpoint age measures seconds since the last status or assignment change. For unassigned READY orders, support and admin responses show whether an offer is active and how many expired. These facts do not establish a cause of lateness. Never publish this token.

```json
{"riders":2,"restaurants":1,"customers":1,"near":{"lat":19.07,"lng":72.88},"rider_capacity":2}
```
```json
{"restaurant_id":"RESTAURANT","total":250,"delivery_location":{"lat":19.09,"lng":72.88}}
```
```json
{"id":"evt-1","type":"payment.succeeded","data":{"order_id":"ORDER","amount":250}}
```

## Deployment

The included Render Blueprint requests a **paid** web service and persistent disk. Review cost before creating it. Connect the public repository via New Blueprint, supply WEBHOOK_SECRET privately with the exact organizer-provided value, and confirm ENABLE_EVAL=true. The blueprint generates JWT_SECRET. Alternatively run the Dockerfile on a continuously running host with HTTPS, an attached writable local volume at /app/data, one instance, and SSE buffering disabled. Do not use ephemeral disks or sleeping hosts.

Use the HTTPS origin without a trailing slash for BASE_URL and set WEBHOOK_SECRET in the local test shell to match the host. Run smoke.py first, then check /docs and /health in an incognito window. Keep the service available through 31 January. This is an isolated evaluation deployment. The mock signing key is shared and actor creation is intentionally public. Never connect real payments or customer data.

## Feature status and AI usage

M1–M6 implemented and exercised locally. M7 uses a local nearest-example text classifier and explicit Python tool calls with templated responses. No external LLM or invented delivery causes. G1 and G2 included. Two-stop suggestions, surge priority and rate limits are covered by test_bonus.py. The hosted smoke test and simulation are documented above. Official evaluation is pending.

AI usage log, 25 December 2026 — ChatGPT/Codex interpreted the brief, generated the initial implementation, tests, deployment configuration and documentation, ran local Python tests and diagnosed a proxy issue in the simulator. ChatGPT/Codex also proposed patches for dispatch recovery, throughput, Windows cleanup, network retries, smoke test isolation, support diagnostics and CI. Ankit applied patches, ran Windows and Railway tests, and managed the repository and deployment.

26 December 2026 — ChatGPT/Codex prepared the route planner, surge scheduling, rate-limit changes, bonus tests and documentation. The local 300-order simulation after these changes completed in 46.58 seconds with 100 riders, 870 pings and no duplicate winners or observed overloads. Local and hosted timings are not directly comparable.

ChatGPT/Codex also helped separate delivery timing from cleanup and prepare the manual benchmark workflow and results summary. Ankit configured the workflow secret and ran the hosted benchmark.
