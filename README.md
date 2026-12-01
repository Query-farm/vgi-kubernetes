<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query a Live Kubernetes Cluster's Pods, Nodes, Workloads and RBAC in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-kubernetes/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-kubernetes/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-kubernetes/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-kubernetes?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/kubernetes/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-BSD Zero Clause License-blue" alt="License: BSD Zero Clause License"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-kubernetes</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

`kubectl get` answers one question about one kind of object at a time. This worker puts the
Kubernetes API behind SQL tables, so "which containers were OOM-killed", "how much CPU is
requested per node", "who can read secrets in this namespace, via which binding" or "which
custom resources are not ready" become a `JOIN` and a `GROUP BY`.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/kubernetes/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'kubernetes' AS kubernetes (
  TYPE vgi,
  LOCATION 'github-auto://Query-farm/vgi-kubernetes'
);

-- Namespaces with their pod security enforcement level
SELECT name, phase, labels['pod-security.kubernetes.io/enforce'] AS enforce FROM kubernetes.main.namespaces ORDER BY name;

-- Allocatable CPU cores and memory GiB per ready node
SELECT name, allocatable_cpu_millicores / 1000.0 AS cpu_cores, allocatable_memory_bytes / 2^30 AS memory_gib FROM kubernetes.main.nodes WHERE ready ORDER BY name;

-- Pods not running or succeeded, with their reason
SELECT namespace, name, phase, reason FROM kubernetes.main.pods WHERE phase NOT IN ('Running', 'Succeeded') ORDER BY namespace, name;
```

## Credentials

The worker never reads `~/.kube/config` or `$KUBECONFIG` on its own. Credentials come from a
DuckDB secret of `TYPE kubernetes`:

| Field | Meaning |
|---|---|
| `KUBECONFIG` | A kubeconfig file's contents, as YAML or base64. Exec / auth-provider plugins in it (EKS, GKE, ...) run on the worker's host, as with kubectl. Redacted. |
| `CONTEXT` | Context in `KUBECONFIG`; default its current-context. |
| `SERVER` | API server URL. Overrides the kubeconfig's server. |
| `TOKEN` | Bearer token (e.g. `kubectl create token <sa>`). Redacted. |
| `CERTIFICATE_AUTHORITY_DATA` | PEM or base64 PEM CA bundle; default the system roots. |
| `CLIENT_CERTIFICATE_DATA`, `CLIENT_KEY_DATA` | PEM or base64 client certificate and key (mTLS). The key is redacted. |
| `TLS_SERVER_NAME` | Name to verify in the server certificate. |
| `INSECURE_SKIP_TLS_VERIFY` | `'true'` to skip certificate verification (test clusters only). |

ATTACH options:

| Option | Meaning |
|---|---|
| `use_local_kubeconfig true` | **Opt in** to the local kubeconfig (`$KUBECONFIG`, else `~/.kube/config`) when no `kubernetes` secret is set. Off by default. |
| `context '<name>'` | Kubeconfig context to use (local or the secret's); overrides the secret's `CONTEXT`. |
| `secret '<name>'` | Which `kubernetes` secret to use when there are several: one ATTACH per cluster. |
| `resource_tables '<g>/<v>/<resource>, ...'` | Expose these resources as tables in schema `resources` (see below). `'all'` discovers every listable resource at ATTACH, which needs `use_local_kubeconfig` (DuckDB secrets are not available at ATTACH time). |
| `configmap_values true` | Fill `configmaps.data`; by default only the keys are returned. |
| `page_size <n>` | Objects per list page (`limit=`), default 500, max 5000. |

```sql
CREATE SECRET prod (TYPE kubernetes, KUBECONFIG '...', CONTEXT 'prod');
CREATE SECRET staging (TYPE kubernetes, KUBECONFIG '...', CONTEXT 'staging');
ATTACH 'kubernetes' AS prod (TYPE vgi, LOCATION '...', secret 'prod');
ATTACH 'kubernetes' AS staging (TYPE vgi, LOCATION '...', secret 'staging');
SELECT 'prod' AS cluster, count(*) FROM prod.main.pods UNION ALL
SELECT 'staging', count(*) FROM staging.main.pods;
```

The identity needs only `get`, `list` and `watch` (plus `get` on `pods/log` for `pod_logs`);
the built-in `view` ClusterRole covers everything except secrets, RBAC objects and logs.

**Secrets never leak.** `secrets` lists names, types and keys only. kubectl's
`last-applied-configuration` annotation (which embeds the data of an applied Secret) is
redacted on Secrets and ConfigMaps, and `resources('v1', 'secrets')` replaces every data
value with `<redacted>`.

## Documentation

- **[Orchard: Query a Live Kubernetes Cluster's Pods, Nodes, Workloads and RBAC](https://query.farm/products/orchard/connectors/kubernetes/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/kubernetes/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make check   # everything CI runs: lint, unit tests, SQL tests, metadata lint
```

## License

BSD Zero Clause License, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
