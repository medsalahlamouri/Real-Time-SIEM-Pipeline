# Attack simulation

The simulation environment (`simulation/`) consists of two containers:

| Container | Image | Role |
|---|---|---|
| `ubuntu-srv` | Ubuntu 24.04 | Monitored Linux server: OpenSSH, Nginx, rsyslog and Filebeat, which ships the logs to Logstash |
| `attacker` | Alpine 3.20 | Attacker machine: runs real SSH and HTTP attacks against `ubuntu-srv` |

The rules can also be triggered by injecting events directly into Kafka.

## Attacker container (recommended)

```bash
docker compose run --rm attacker              # the 3 scenarios in a row
docker compose run --rm attacker web          # 5 valid pages + 25 missing pages → http_error_spike
docker compose run --rm attacker bruteforce   # 6 wrong passwords (account "admin") → bruteforce_ssh
docker compose run --rm attacker success      # 3 failures then the right password → success_after_failures
```

These are real SSH connections and real HTTP requests: `ubuntu-srv` writes its logs, Filebeat ships them, and Spark detects the attack. Result observed during testing:

```
[detection] ALERT [http_error_spike] 25 HTTP errors on ubuntu-srv from 1 IP address(es)
[detection] ALERT [bruteforce_ssh] 9 SSH failures from 172.20.0.13 (targeted accounts: admin, webadmin)
[detection] ALERT [success_after_failures] Successful login of account webadmin on ubuntu-srv after 3 failure(s) (IP: 172.20.0.13)
```

The IP address shown is the attacker container's address on the Docker network. It changes with each `run`.

## Manual attacks from the Docker host (PowerShell)

`ubuntu-srv` publishes SSH on `127.0.0.1:2222` and Nginx on `127.0.0.1:8090`. On the first `ssh`, answer `yes` to the host key prompt.

```powershell
1..6  | ForEach-Object { ssh -p 2222 fake_user@localhost }                               # wrong passwords
1..25 | ForEach-Object { curl.exe -s -o NUL http://localhost:8090/missing-page-$_ }      # 404 errors
ssh -p 2222 webadmin@localhost                                                          # 3 failures then "webadmin"
```

Seen from `ubuntu-srv`, the source address is then the gateway of the Docker network.

## Test events injected into Kafka (without ubuntu-srv)

```bash
docker compose exec kafka sh /tests/inject-test-events.sh
```

The script injects 37 events in the common schema format, on host `web01`. It triggers the 3 rules within 10 to 20 seconds:
- `bruteforce_ssh`: 6 failures from `192.168.1.40`;
- `http_error_spike`: 25 HTTP 404 errors;
- `success_after_failures`: login of `root` after the failures.
