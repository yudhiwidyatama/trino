# Current Build & Deployment Process Guide (Trino 455-SNAPSHOT)

> **Purpose**: Practical reference documenting how the **current** (`mysql-protocol-proxy-plan`, Trino `455-SNAPSHOT`) local build, OpenShift in-cluster image build, and deployment pipeline work—including all environment quirks and workarounds already solved.

---

## 1. End-to-End Pipeline Overview

```
Local repo (branch: mysql-protocol-proxy-plan)
  ├── git push yudhiremote mysql-protocol-proxy-plan              (GitHub backup)
  └── git push https://gitlab.telkom.co.id/dit-epd/big-data/trino.git mysql-protocol-proxy-plan
                                                                  (requires Telkom VPN)
                                      │
                                      ▼
OpenShift BuildConfig: trino-mysql-proxy (namespace: epd-financeapps)
  • Source: GitLab branch `mysql-protocol-proxy-plan` (auth via `secret/trino-gitlab-secret`)
  • Strategy: Docker (`Dockerfile.openshift`), limits: 4 CPU / 8Gi RAM
  • Base image: `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:base`
  • Output: `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:455-mysql-proxy`
                                      │
                                      ▼
OpenShift Deployments (namespace: epd-financeapps)
  • deployment/trino-chart-coordinator (1 replica, ports 8080 + 3306)
  • deployment/trino-chart-worker      (3 replicas)
  • service/trino-chart-mysql-np       (NodePort 3306:31485 → metal013.kpaasjtn1.telkom.co.id:31485)
```

---

## 2. Prerequisites

| Requirement | Details |
| :--- | :--- |
| **Telkom VPN** | Must be active to reach `gitlab.telkom.co.id` and the OpenShift cluster via `oc48`. |
| **OpenShift CLI** | `oc48` (already authenticated to namespace `epd-financeapps`). |
| **Local Java** | JDK 22+ installed on the host (needed for `./mvnw` locally). Note: when running from an agent sandbox, `./mvnw` may fail with `Unable to locate a Java Runtime` unless run outside the sandbox. |
| **Git Remotes** | `yudhiremote` = `https://github.com/yudhiwidyatama/trino.git` (GitHub). GitLab is pushed directly by URL: `https://gitlab.telkom.co.id/dit-epd/big-data/trino.git`. |

---

## 3. Local Build & Test Commands

Always run with `-Dair.check.skip-all=true` to bypass Airlift checkstyle/modernizer/dependency-analyze overhead during iteration:

```bash
# Run all MySQL protocol unit + mock Connector/J integration tests (~5s)
./mvnw test -pl lib/trino-mysql-protocol -Dair.check.skip-all=true

# Run a single test class
./mvnw test -pl lib/trino-mysql-protocol -Dtest=TestMysqlSystemVariableHandler -Dair.check.skip-all=true

# Compile Oracle connector (main + test classes, ~5s)
./mvnw test-compile -pl plugin/trino-oracle -Dair.check.skip-all=true
```

---

## 4. Push, Rebuild & Redeploy Commands

### Step 1: Push commits to GitHub & GitLab
```bash
git push yudhiremote mysql-protocol-proxy-plan
git push https://gitlab.telkom.co.id/dit-epd/big-data/trino.git mysql-protocol-proxy-plan
```
> **Important**: OpenShift builds from **GitLab**, not GitHub. If you only push to `yudhiremote`, the OpenShift build will rebuild the old commit.

### Step 2: Start the OpenShift Docker build (~8–10 minutes)
```bash
oc48 start-build trino-mysql-proxy -n epd-financeapps --follow
```
Wait for:
```
Successfully pushed image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino@sha256:...
Push successful
```

### Step 3: Roll out to Coordinator & Workers
Because both deployments reference the mutable tag `trino:455-mysql-proxy` (with `imagePullPolicy: Always`), trigger a rolling restart:
```bash
oc48 rollout restart deployment/trino-chart-coordinator deployment/trino-chart-worker -n epd-financeapps
oc48 rollout status deployment/trino-chart-coordinator -n epd-financeapps --timeout=300s
oc48 rollout status deployment/trino-chart-worker -n epd-financeapps --timeout=300s
```

### Step 4: Verify Pods
```bash
oc48 get pods -n epd-financeapps | grep trino-chart
```
Expected: `1/1 Running` for `trino-chart-coordinator-*` and `3` pods `1/1 Running` for `trino-chart-worker-*`.

---

## 5. How `Dockerfile.openshift` Works (and Why Each Workaround Exists)

`Dockerfile.openshift` is a 2-stage build designed specifically to work inside the OpenShift build pod (`4 CPU / 8Gi RAM`, `MAVEN_OPTS="-Xmx4g"`):

### 1. Internal OpenShift Base Image (`epd-financeapps/trino:base`)
- **Line 1 & 46**: `FROM image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:base`
- **Why**: `harbor.telkom.co.id/dockerhub-proxy/trinodb/trino:454` is no longer available on Docker Hub / Harbor. We tagged a known-good 455 build (`sha256:ac2bbb6ad28e8e46390f6051c14246669a849d772fe906230ffe9a91082faf1f`, originally built on `trino:454`) as `epd-financeapps/trino:base` in the internal OpenShift registry so builds never depend on external Docker Hub availability.
- **Do not overwrite `trino:base`** unless intentionally migrating to a new JDK/base version.

### 2. Installing `gzip` in Builder Stage
- `microdnf install -y gzip`
- **Why**: The minimal UBI 9 Trino runtime image does not include `gzip`, which `./mvnw` requires when unpacking Maven.

### 3. Reusing Prebuilt Web UI Static Assets
```bash
mkdir -p core/trino-web-ui/target/classes
WEBUI_JAR=$(ls /usr/lib/trino/lib/trino-web-ui-*.jar | head -n 1)
(cd core/trino-web-ui/target/classes && "${JAVA_HOME}/bin/jar" xf "${WEBUI_JAR}" webapp webapp-preview oauth2)
python3 -c "p='core/trino-web-ui/pom.xml'; s=open(p).read(); open(p,'w').write(s[:s.index('<plugins>')]+s[s.index('</plugins>')+10:])"
```
- **Why**: Building `core/trino-web-ui` from scratch triggers `frontend-maven-plugin` to download Node.js/npm/yarn packages inside the build pod, which is slow and prone to proxy/network failures. Extracting the prebuilt `webapp`, `webapp-preview`, and `oauth2` assets from the base image's `trino-web-ui-*.jar` and stripping `<plugins>` from `core/trino-web-ui/pom.xml` completely skips Node/npm.

### 4. Slimmed Provisio Descriptor (`trino-openshift.xml`)
- `cp core/trino-server/src/main/provisio/trino-openshift.xml core/trino-server/src/main/provisio/trino.xml`
- **Why**: Standard Trino builds ~60+ connectors and overflows the 8Gi build pod. `trino-openshift.xml` packages only the **13 active plugins** used in `epd-financeapps`:
  - Connectors: `oracle`, `mysql`, `postgresql`, `iceberg`, `hive` (+ `lib/trino-hdfs`), `tpcds`, `tpch`
  - System plugins: `exchange-filesystem`, `jmx`, `memory`, `password-authenticators`, `resource-group-managers`, `session-property-managers`
- **Important**: If you add a new connector to `trino-openshift.xml`, you **must also** add its module path to the `-pl ...` list in Step 1 of `Dockerfile.openshift`.

### 5. Two-Step Maven Build + In-Build Unit Tests
1. **Step 1 (`install`)**: Compiles and installs `client/trino-cli`, `core/trino-server-main`, `service/trino-mysql-proxy`, `lib/trino-hdfs`, and the active plugins (`-am`) into the builder's local `~/.m2` repository (`-T 2C -DskipTests -Dair.check.skip-all=true -Dmaven.gitcommitid.skip=true`).
2. **Unit tests**: Runs `./mvnw -B test -Dair.check.skip-all=true -Dmaven.gitcommitid.skip=true -pl lib/trino-mysql-protocol`. A test failure here will fail the image build before pushing.
3. **Step 2 (`package`)**: Runs provisio packaging on `core/trino-server` (`-Denforcer.skip=true`) to produce `core/trino-server/target/trino-server-455-SNAPSHOT.tar.gz`.

### 6. Staging & Runtime Overlay
- Extracts `trino-server-455-SNAPSHOT.tar.gz` using `python3` (`tarfile`) because GNU `tar` is not installed in the minimal UBI image.
- Overlays `core/docker/bin/*` (`run-trino`, `health-check`), copies `/usr/lib/trino/bin/libjvmkill.so` from the base image, and copies the executable `trino-cli` jar to `/usr/bin/trino`.
- Final runtime stage wipes `/usr/lib/trino/*` and `/usr/bin/trino`, copies staged artifacts with `--chown=trino:trino`, exposes ports `8080` and `3306`, and runs as `USER trino:trino`.

---

## 6. Known Gotchas & Troubleshooting

| Symptom | Cause & Fix |
| :--- | :--- |
| `Could not resolve host: gitlab.telkom.co.id` | Telkom VPN is not connected. Connect VPN before pushing to GitLab or running `oc48`. |
| `artifact dockerhub-proxy/trinodb/trino:454 not found` | Harbor no longer caches `trino:454`. Always use `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:base` in `Dockerfile.openshift`. |
| Build fails with `trino-hdfs` missing during provisio | `hive` and `iceberg` in `trino-openshift.xml` unpack `trino-hdfs:zip`. Ensure `lib/trino-hdfs` stays in the `-pl` list in `Dockerfile.openshift`. |
| `Unable to locate a Java Runtime` running `./mvnw` locally | Agent terminal sandbox blocks host JVM discovery. Re-run `./mvnw` outside the sandbox (`BypassSandbox: true`). |
| `git commit` / `git cherry-pick` fails with `.git/index.lock: Operation not permitted` | Agent terminal sandbox restricts writes inside `.git/`. Re-run git write commands outside the sandbox. |
| Rollout hangs on `0 of 1 updated replicas are available` | Check pod logs with `oc48 logs -l app=trino,component=coordinator -n epd-financeapps --tail=100` (usually a typo in `configmap/trino-chart-coordinator` or a catalog config). |
