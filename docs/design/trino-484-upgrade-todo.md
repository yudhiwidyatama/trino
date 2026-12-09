# Handover & Upgrade TODO: Trino 455-SNAPSHOT → 484-SNAPSHOT (`mysql-484`)

> **Purpose**: This document is a self-contained handover for another agent session to upgrade our custom Trino fork from **455-SNAPSHOT** (`mysql-protocol-proxy-plan`) to **484-SNAPSHOT** on a new branch **`mysql-484`**, preserving all custom features and safely deploying to OpenShift (`epd-financeapps`).

---

## 1. Context & Reference Map

### Git Branches & Commits
- **Current production branch**: `mysql-protocol-proxy-plan` (HEAD: `a689c3e80c8`, based on Trino **455-SNAPSHOT**, `airbase:165`, JDK 22)
- **Target base branch**: `oracleindex` (`7029400b12c`, based on Trino **484-SNAPSHOT**, `airbase:415`, JDK 25 / `temurin jdk-25.0.4+7`)
  - `oracleindex` **already contains** the Oracle `index` table property feature (`Add support for 'index' table property in Oracle connector`), so branching `mysql-484` from `oracleindex` gives us Trino 484 + Oracle `index` out of the box.
- **Common ancestor (455 base)**: `b512dfee3c46d1c35c06bfdbb18460adc5fb9e91`
- **Remotes**:
  - `yudhiremote`: `https://github.com/yudhiwidyatama/trino.git`
  - GitLab (used by OpenShift `BuildConfig`, requires Telkom VPN): `https://gitlab.telkom.co.id/dit-epd/big-data/trino.git`

### Custom Features to Carry Forward from `mysql-protocol-proxy-plan`
| Feature | Source Commit(s) on `mysql-protocol-proxy-plan` | Scope |
| :--- | :--- | :--- |
| **Oracle `index` table property** | `a855bbcd2a3` (already in `oracleindex` as `7029400b12c`) | Already present on `oracleindex` — **do not re-apply** |
| **Oracle table splitting (`oraclesplit_clean`)** | `51da6c1c0c3` | `plugin/trino-oracle/` (`OracleClient.java`, `OracleConfig.java`, `OracleSessionProperties.java`, `QueryEnhancedInfo.java`, `SplittingRule.java`, `TestOracleConfig.java`, `TestOracleSplittingRule.java`, `pom.xml`) |
| **MySQL wire protocol library & standalone proxy** | `cdde55ba977`, `0210760ae6b`, `5c7d185942f` | New modules: `lib/trino-mysql-protocol/`, `service/trino-mysql-proxy/`<br>Modified upstream: root `pom.xml`, `core/trino-main/pom.xml`, `core/trino-main/src/main/java/io/trino/server/CoordinatorModule.java` |
| **OpenShift build & deployment files** | `454232964ad`, `4ea8502218e`, `2fe447adc76`, `a689c3e80c8` | `Dockerfile.openshift`, `core/trino-server/src/main/provisio/trino-openshift.xml`, `docs/design/openshift-mysql-protocol-deployment-plan.md` |

### OpenShift Environment (`oc48`, namespace `epd-financeapps`)
- **Deployments**: `trino-chart-coordinator` (1 replica), `trino-chart-worker` (3 replicas)
- **ConfigMaps**: `trino-chart-coordinator`, `trino-chart-worker`, plus 24 catalog configs
- **Services**: `trino-chart` (`8080/TCP`, `3306/TCP`), `trino-chart-mysql-np` (NodePort `3306:31485/TCP`, externally `metal013.kpaasjtn1.telkom.co.id:31485`)
- **BuildConfig**: `trino-mysql-proxy` (currently tracks `mysql-protocol-proxy-plan`, outputs to `ImageStreamTag trino:455-mysql-proxy`)
- **Internal Registry Base Image**: `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:base` is JDK 22 (from Trino 454) — **cannot** be used for Trino 484 (requires JDK 25).

---

## 2. Important Rules for the Next Agent Session

1. **Do NOT run `git merge` between `mysql-protocol-proxy-plan` and `oracleindex`.**
   - Always create a fresh branch `mysql-484` starting from `oracleindex`, and port/copy the custom features onto it.
2. **Do NOT touch or overwrite `mysql-protocol-proxy-plan` or the live `trino:455-mysql-proxy` tag** until the 484 image is built and verified (use a new ImageStream tag such as `trino:484-mysql-proxy` and a separate BuildConfig or staging deployment first).
3. **Environment prerequisites**:
   - Local compilation/tests require **JDK 25** (`java -version` must be 25.x).
   - Pushing to `gitlab.telkom.co.id` and running `oc48` commands require the user's **Telkom VPN** to be active.

---

## 3. Step-by-Step Upgrade Checklist

### Phase 1: Branch Setup & Prerequisites
- [ ] **1.1 Verify local JDK 25**
  - Run `java -version` (Trino 484 specifies `<air.java.version>25.0.1</air.java.version>`). If JDK 25 is not installed locally, ask the user or build in OpenShift.
- [ ] **1.2 Create the `mysql-484` branch from `oracleindex`**
  ```bash
  git checkout -b mysql-484 oracleindex
  ```
- [ ] **1.3 Verify Harbor / OpenShift base image for JDK 25 / Trino 483-484**
  - Check whether `harbor.telkom.co.id/dockerhub-proxy/trinodb/trino:483` (or `484` / latest available Trino 48x image) is pullable from OpenShift, or mirror an official `trinodb/trino:48x` image into `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:base-484`.
  - Confirm the base image has:
    - JDK 25 (`${JAVA_HOME}/bin/java -version`)
    - `/usr/lib/trino/bin/libjvmkill.so`
    - `/usr/lib/trino/lib/trino-web-ui-*.jar` (prebuilt Web UI static assets to avoid Node/npm downloads during OpenShift builds)

### Phase 2: Port `lib/trino-mysql-protocol` and `service/trino-mysql-proxy`
- [ ] **2.1 Copy the standalone modules from `mysql-protocol-proxy-plan`**
  ```bash
  git checkout mysql-protocol-proxy-plan -- lib/trino-mysql-protocol service/trino-mysql-proxy docs/design/
  ```
- [ ] **2.2 Register modules in root `pom.xml` and `core/trino-main/pom.xml`**
  - Compare `git show mysql-protocol-proxy-plan:pom.xml` vs `HEAD:pom.xml` (only ~8 lines added for `<module>lib/trino-mysql-protocol</module>`, `<module>service/trino-mysql-proxy</module>`, and `<dependencyManagement>` entries).
  - Add `trino-mysql-protocol` dependency to `core/trino-main/pom.xml`.
  - Update `<parent><version>` in `lib/trino-mysql-protocol/pom.xml` and `service/trino-mysql-proxy/pom.xml` from `455-SNAPSHOT` → `484-SNAPSHOT` (and update any managed dependency/plugin versions if Airbase 415 changed them).
- [ ] **2.3 Re-apply coordinator wiring in `CoordinatorModule.java`**
  - Inspect `git diff b512dfee3c46d1c35c06bfdbb18460adc5fb9e91..mysql-protocol-proxy-plan -- core/trino-main/src/main/java/io/trino/server/CoordinatorModule.java` and apply the `MysqlProtocolModule` installation into 484's `CoordinatorModule.java`.
- [ ] **2.4 Adapt to Trino 484 `trino-client` & Airlift API changes**
  - Watch for changes in:
    - `io.trino.client.ClientSession` (builder/getters had ~101 lines of upstream changes between 455 and 484)
    - `io.trino.client.OkHttpUtil` / `StatementClientFactory`
    - `io.airlift.*` annotations/config/bootstrap classes (Airbase `165` → `415`)
- [ ] **2.5 Run all MySQL protocol unit & mock tests**
  ```bash
  ./mvnw test -pl lib/trino-mysql-protocol -Dair.check.skip-all=true
  ```
  - All 32+ tests (including `TestMysqlProtocolWithMockTrino`, `TestMysqlSystemVariableHandler`, `TestMysqlSqlPreprocessor`) must pass.
- [ ] **2.6 Commit MySQL protocol port on `mysql-484`**

### Phase 3: Port `oraclesplit_clean` (`plugin/trino-oracle`)
- [ ] **3.1 Review the exact `oraclesplit_clean` diff**
  ```bash
  git show --stat 51da6c1c0c3
  ```
- [ ] **3.2 Copy new helper/test files and port changes into `plugin/trino-oracle`**
  - New files: `QueryEnhancedInfo.java`, `SplittingRule.java`, `TestOracleSplittingRule.java`
  - Modified files: `plugin/trino-oracle/pom.xml`, `OracleConfig.java`, `OracleSessionProperties.java`, `TestOracleConfig.java`, `OracleClient.java`
  - **Key conflict area**: `OracleClient.java` has ~345 lines of upstream changes between 455 and 484 (including `BaseJdbcClient`, `RemoteTableName`, `filterRemoteSchema`, and query/split APIs). Keep 484's existing `OracleTableProperties` / `index` support intact while porting the ~667 lines of splitting logic.
- [ ] **3.3 Compile and run Oracle unit tests**
  ```bash
  ./mvnw test-compile -pl plugin/trino-oracle -Dair.check.skip-all=true
  ./mvnw test -pl plugin/trino-oracle -Dtest=TestOracleConfig,TestOracleSplittingRule -Dair.check.skip-all=true
  ```
- [ ] **3.4 Commit `oraclesplit_clean` port on `mysql-484`**

### Phase 4: Update OpenShift Build Configuration
- [ ] **4.1 Copy and update `Dockerfile.openshift` & `trino-openshift.xml`**
  - Copy from `mysql-protocol-proxy-plan`:
    ```bash
    git checkout mysql-protocol-proxy-plan -- Dockerfile.openshift core/trino-server/src/main/provisio/trino-openshift.xml
    ```
  - Update `Dockerfile.openshift`:
    - Change `FROM` base image to the new JDK 25 base (`image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:base-484`).
    - Replace all `455-SNAPSHOT` path references with `484-SNAPSHOT` (`trino-server-484-SNAPSHOT.tar.gz`, `trino-cli-484-SNAPSHOT-executable.jar`).
    - Check whether `core/trino-web-ui` build/packaging structure changed in 484 (Web UI assets extraction step).
    - Check whether `lib/trino-hdfs` or any plugin module paths in `-pl ...` were renamed or removed between 455 and 484 (compare against 484's `core/trino-server/src/main/provisio/trino.xml`).
  - Update `core/trino-server/src/main/provisio/trino-openshift.xml` by diffing against 484's `core/trino-server/src/main/provisio/trino.xml` for our active plugins:
    - Connectors: `oracle`, `mysql`, `postgresql`, `iceberg`, `hive`, `tpcds`, `tpch`
    - System plugins: `exchange-filesystem`, `jmx`, `memory`, `password-authenticators`, `resource-group-managers`, `session-property-managers`
- [ ] **4.2 Push `mysql-484` to GitHub (`yudhiremote`) and GitLab**
  ```bash
  git push -u yudhiremote mysql-484
  git push https://gitlab.telkom.co.id/dit-epd/big-data/trino.git mysql-484
  ```
- [ ] **4.3 Build `trino:484-mysql-proxy` in OpenShift**
  - Create a new BuildConfig `trino-mysql-proxy-484` (pointing to branch `mysql-484`, outputting to `ImageStreamTag trino:484-mysql-proxy`) so `trino:455-mysql-proxy` remains untouched for instant rollback.
  - Run `oc48 start-build trino-mysql-proxy-484 -n epd-financeapps --follow` and verify `Push successful`.

### Phase 5: Audit OpenShift Configs (455 → 484 Breaking Changes) & Rollout
- [ ] **5.1 Back up current live OpenShift manifests**
  - Export `deployment`, `configmap`, `service` in `epd-financeapps` to `openshift-backups/<date>-pre-484/`.
- [ ] **5.2 Audit `jvm.config`, `config.properties`, and all 24 catalog configs for 455 → 484 removals/renames**
  - Check JDK 25 `jvm.config` flags (e.g., G1GC/incubator/vector flags — compare against 484's `core/docker/default/etc/jvm.config`).
  - Check Hive / Iceberg / Oracle / MySQL / PostgreSQL catalog properties (notably Hive/Iceberg filesystem & metastore properties that changed across 455–484).
- [ ] **5.3 Test in a canary/staging pod or temporary deployment first**
  - Start a single test coordinator pod with `trino:484-mysql-proxy` and the existing catalog ConfigMaps to catch any startup config validation errors **before** touching production `trino-chart-coordinator` / `trino-chart-worker`.
- [ ] **5.4 Roll out to `trino-chart-coordinator` and `trino-chart-worker`**
  - Update image to `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:484-mysql-proxy`.
  - Verify `oc48 rollout status` for both deployments.
- [ ] **5.5 End-to-end verification**
  - Verify `/v1/info` reports `484-SNAPSHOT` and `system.runtime.nodes` shows `1` coordinator + `3` workers `active`.
  - Verify `SHOW CATALOGS` lists all 24 catalogs + `system` and sample queries succeed across Oracle, Iceberg, Hive, MySQL, PostgreSQL.
  - Verify Oracle splitting rule + `WITH (index = ARRAY[...])` table property.
  - Verify MySQL Workbench & Sequel Pro on `metal013.kpaasjtn1.telkom.co.id:31485` (`SET SQL_SAFE_UPDATES=1`, `SHOW DATABASES` flattened `catalog.schema`, `USE`, backquoted queries).

---

## 4. Rollback Plan

Because `trino:455-mysql-proxy` (`sha256:579e70cd41fb123a8611ede0eae012878243af9ff4e101556119fea17cfcb4bd`) is preserved as a separate ImageStream tag, rolling back is immediate:
1. Restore backed-up ConfigMaps from `openshift-backups/<date>-pre-484/` if any were modified.
2. Switch `deployment/trino-chart-coordinator` and `deployment/trino-chart-worker` back to `image-registry.openshift-image-registry.svc:5000/epd-financeapps/trino:455-mysql-proxy`.
