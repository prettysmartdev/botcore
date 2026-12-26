# A dashboard and alerts for botcore

| File | What it is |
|---|---|
| [`dashboard.json`](dashboard.json) | A Grafana dashboard for all metrics of botcore's server |
| [`alerts.yaml`](alerts.yaml) | Alert rules for Prometheus |

Both only need what botcore has at `/metrics`. [`operations.md`](../../aspec/devops/operations.md) says what each metric means and why each alert is there.

## Prometheus

Have it read each instance, not a load balancer in front of them, and load the rules:

```yaml
rule_files:
  - alerts.yaml
scrape_configs:
  - job_name: botcore
    static_configs:
      - targets: ["botcore-1:9090", "botcore-2:9090"]
```

The address is that of `BOTCORE_OPS_LISTEN`, or of `BOTCORE_LISTEN` without it. If that one has TLS, add `scheme: https`.

- The limits are a start. Change them to what is normal for you, and `severity` to what your Alertmanager goes by. `critical` is on what stops turns or readers.
- Leave out `BotcoreBusAway` if you run with `BOTCORE_BUS=poll`.
- The alerts tell the instances apart by the labels `job` and `instance`, which Prometheus gives every series. Leave `instance` there, with another value for each instance. If your rules for labels drop it or make it the same for several, `BotcoreTurnsLost` and `BotcoreUnknownOutcome` can fire with nothing new when Prometheus couldn't read one of them for a while, and `BotcoreBusAway` takes them for one. If only another label tells them apart, such as `pod`, put that in the place of `instance` in the rules. Labels that come on top, such as the version, do no harm.
- The alerts take all instances that Prometheus knows as one installation. If it reads several, load the rules once for each, with a label that tells them apart in every selector.
- `BotcoreUnknownOutcome` can fire once when Prometheus begins to read an instance that had an unknown outcome before, or reads it again after an hour or more without.

## Grafana

Import `dashboard.json` (Dashboards, New, Import), or put it where Grafana's provisioning looks for dashboards. At the top you choose the data source, the job and the tenants.

- Only the metrics with a `tenant_id` go by the chosen tenants. The others are about whole instances. With `BOTCORE_METRICS_TENANT_LABELS=false`, leave the choice at "All".
- `t_…` and `r_…` are identifiers and not names, because `/metrics` needs no token. `botcore tenants ID` and `botcore runtimes ID` print the names, and the calls `ListTenants` and `ListRuntimes` give them too.
- An empty panel often means that nothing of the kind has happened: a counter is there from the first time that it counts. For the same reason a rate leaves out the first one.
- Every instance reports the numbers of the whole database, such as the unfinished turns. The dashboard takes the largest and never the sum. Do the same in panels of your own.

## After a change

`make observability` checks that every metric and label in the two files is one that botcore has, that each metric is on the dashboard, that the alerts are those of `operations.md`, and that each of them fires when it should. If you change the dashboard in Grafana, export it with the data source as the variable `datasource`.
