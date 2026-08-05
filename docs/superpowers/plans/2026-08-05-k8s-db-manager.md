# K8s Database Manager Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Spring Boot REST service that creates, deletes, and reports on databases hosted in an existing MariaDB and an existing MongoDB inside the same Kubernetes namespace, including asynchronous restore from an uploaded gzipped backup.

**Architecture:** A stateless Spring MVC service acting purely as a database client — it never calls the Kubernetes API. Per-database-engine differences are isolated behind two interfaces (`DatabaseAdmin`, `RestoreEngine`); everything above them is written once. Database creation and user provisioning happen synchronously inside the HTTP request; the restore itself runs on a background single-thread executor with progress tracked in an in-memory job registry.

**Tech Stack:** Java 21, Spring Boot 4.1.0, Maven, MariaDB JDBC driver, MongoDB sync driver, `mariadb` / `mongorestore` CLI binaries, JUnit 5, Testcontainers.

**Source spec:** `docs/superpowers/specs/2026-08-05-k8s-db-manager-design.md`

## Global Constraints

These apply to every task. Every task's requirements implicitly include this section.

- **Java 21**, **Spring Boot 4.1.0**, **Maven**. Base package `com.example.dbmgr`.
- **Starter name:** use `spring-boot-starter-webmvc`, NOT `spring-boot-starter-web` (renamed in Spring Boot 4.0; the old name is deprecated).
- **Jackson 3** is in use. Databind classes live under `tools.jackson.*`; annotations remain under `com.fasterxml.jackson.annotation`. This plan uses plain Java records whose component names match the JSON field names, so **no Jackson annotations are needed anywhere**. Do not add any.
- **Mockito bean replacement:** use `@MockitoBean`, not the removed `@MockBean`.
- **Database name rule** (verbatim from spec §4.5): `^[a-zA-Z][a-zA-Z0-9_]{0,63}$`
- **Generated password charset:** `[A-Za-z0-9]` only, length 32. Symbols are deliberately excluded so passwords never need escaping in SQL literals, URIs, or config files.
- **All MariaDB identifiers in DDL must be wrapped in backticks**, even though the name rule already forbids problematic characters (defence in depth).
- **Both database engines require gzip-compressed backups.** Validation is by magic bytes `1f 8b`, never by filename extension.
- **`spring-boot-starter-jdbc` is on the classpath but `DataSourceAutoConfiguration` must stay excluded** — the service connects to a *server*, not a single database, and builds its own `DataSource`.
- **Commit after every task.** Use conventional commit prefixes (`feat:`, `test:`, `chore:`, `docs:`).
- **Never log a password.** Any command line written to a log goes through `CommandRunner.maskForLogging`.
- **Tests must not be silently skipped in CI.** Tests requiring external CLI binaries use `@EnabledIf` and print a warning when skipped.

## Environment (verified on the development machine)

- **`mvn` is NOT on PATH.** Maven ships bundled inside the IntelliJ IDEA install and must be invoked by full path:

  ```
  C:\Program Files\JetBrains\IntelliJ IDEA Community Edition 2025.2.2\plugins\maven\lib\maven3\bin\mvn.cmd
  ```

  Every `mvn ...` command written in this plan (e.g. `mvn -q test`) must be run as `& "C:\Program Files\JetBrains\IntelliJ IDEA Community Edition 2025.2.2\plugins\maven\lib\maven3\bin\mvn.cmd" -q test` in PowerShell, or with the equivalent quoting in whatever shell is executing the plan. Confirmed working: Apache Maven 3.9.9, resolving Java 21.0.10 via `JAVA_HOME` (`C:\Users\wayne lin\.jdks\ms-21.0.10`).

  If a task's step output doesn't show this, add it to your own shell alias/function once at the start of a session rather than retyping the full path each time — but never assume a bare `mvn` will resolve.

- **`java` is on PATH** (Eclipse Temurin 21.0.10) and `JAVA_HOME` is set to a valid JDK 21 — no extra setup needed for anything that shells out to `java` directly (e.g. the `FakeProcessMain` helper in Task 7).
- **Docker Desktop is installed and `docker` is on PATH** — Testcontainers-based tests (Tasks 11, 12, 13, 14, 18, 19) can run as written.
- **Not yet verified:** whether the `mariadb`, `mongorestore`, and `mongodump` CLI binaries are on PATH. Tasks 13, 14, 18, and 19 use `CliAvailability` (Task 13) to skip with a warning if they are missing — check the test output for `[SKIPPED]` lines rather than assuming a green run covered them.

## File Structure

```
pom.xml
Dockerfile
deploy/deployment.yaml
deploy/service.yaml
src/main/resources/application.yml
src/main/resources/static/openapi.yaml
src/main/java/com/example/dbmgr/
  DbManagerApplication.java              app entry point, autoconfig exclusions
  config/
    MariaDbProperties.java               dbmgr.mariadb.* binding
    MongoDbProperties.java               dbmgr.mongodb.* binding
    RestoreProperties.java               dbmgr.restore.* binding
    AuthProperties.java                  dbmgr.auth.* binding
    SecurityConfig.java                  Basic Auth filter chain, user store
    DataSourceConfig.java                MariaDB DataSource + JdbcTemplate
    MongoClientConfig.java               MongoClient from credentials
    ExecutorConfig.java                  bounded restore executor
  api/
    DatabaseController.java              /api/v1/{dbType}/databases
    JobController.java                   /api/v1/jobs/{jobId}
    GlobalExceptionHandler.java          exception -> RFC 9457 ProblemDetail
    dto/                                 request/response records
  core/
    DatabaseProvisioningService.java     create + delete lifecycle
    DatabaseQueryService.java            describe + list
    RestoreOrchestrator.java             background restore + post-restore verification
    DatabaseNameValidator.java           name whitelist
    CredentialGenerator.java             SecureRandom password
    BackupInspector.java                 gzip check, SQL pre-scan
    exception/                           domain exceptions
  job/
    JobStatus.java  RestoreJob.java  JobRegistry.java  JobCleanupTask.java
  provider/
    DbType.java  DatabaseAdmin.java  RestoreEngine.java
    DatabaseStats.java  ProviderRegistry.java
    mariadb/ MariaDbAdmin.java  MariaDbRestoreEngine.java
    mongodb/ MongoDbAdmin.java  MongoRestoreEngine.java
  process/
    CommandRunner.java  CommandResult.java  CountingInputStream.java
  upload/
    UploadStore.java
src/test/java/com/example/dbmgr/
  testsupport/ CliAvailability.java  FakeProcessMain.java  BackupFixtures.java
  ...mirrors main packages...
```

**Decisions that deviate from the spec's file list, and why:**

1. **One `DatabaseController` instead of `MariaDbController` + `MongoDbController`.** The API contract in spec §4 makes `dbType` a *path variable*, so two controllers would be byte-identical duplicates differing only in a constant. One controller resolving `DbType.fromPath(dbType)` is the DRY implementation of the same contract.
2. **`DatabaseQueryService` added alongside `DatabaseProvisioningService`.** Folding describe/list into the provisioning service would make it a god class. Read paths and write paths get separate, small services.

---

## Task 1: Maven project skeleton and application entry point

**Files:**
- Create: `pom.xml`
- Create: `src/main/java/com/example/dbmgr/DbManagerApplication.java`
- Create: `src/main/resources/application.yml`
- Test: `src/test/java/com/example/dbmgr/DbManagerApplicationTest.java`

**Interfaces:**
- Consumes: nothing (first task)
- Produces: a buildable Maven module with base package `com.example.dbmgr`; `DbManagerApplication` as the `@SpringBootApplication` class that every `@SpringBootTest` will bootstrap.

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/DbManagerApplicationTest.java`:

```java
package com.example.dbmgr;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class DbManagerApplicationTest {

    private final ApplicationContext context;

    DbManagerApplicationTest(ApplicationContext context) {
        this.context = context;
    }

    @Test
    void applicationContextLoads() {
        assertThat(context).isNotNull();
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test`
Expected: FAIL — there is no `pom.xml` yet, so Maven cannot run at all ("no POM in this directory").

- [ ] **Step 3: Create the POM**

Create `pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>4.1.0</version>
        <relativePath/>
    </parent>

    <groupId>com.example</groupId>
    <artifactId>dbmgr</artifactId>
    <version>0.1.0-SNAPSHOT</version>
    <name>k8s-database-manager</name>
    <description>REST API for managing MariaDB and MongoDB databases in a Kubernetes namespace</description>

    <properties>
        <java.version>21</java.version>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-webmvc</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-security</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-actuator</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-jdbc</artifactId>
        </dependency>
        <dependency>
            <groupId>org.mariadb.jdbc</groupId>
            <artifactId>mariadb-java-client</artifactId>
        </dependency>
        <dependency>
            <groupId>org.mongodb</groupId>
            <artifactId>mongodb-driver-sync</artifactId>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-webmvc-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.security</groupId>
            <artifactId>spring-security-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>mariadb</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>mongodb</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

Version numbers for `mariadb-java-client`, `mongodb-driver-sync`, and all Testcontainers artifacts are omitted deliberately — `spring-boot-starter-parent` manages them.

- [ ] **Step 4: Create the application class**

Create `src/main/java/com/example/dbmgr/DbManagerApplication.java`:

```java
package com.example.dbmgr;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * The JDBC starter is on the classpath for JdbcTemplate, but this service connects to a
 * MariaDB *server* rather than one specific database and builds its own DataSource in
 * DataSourceConfig. DataSourceAutoConfiguration would fail at startup looking for
 * spring.datasource.url, so it is excluded.
 */
@SpringBootApplication(exclude = DataSourceAutoConfiguration.class)
@ConfigurationPropertiesScan
@EnableScheduling
public class DbManagerApplication {

    public static void main(String[] args) {
        SpringApplication.run(DbManagerApplication.class, args);
    }
}
```

- [ ] **Step 5: Create the base configuration file**

Create `src/main/resources/application.yml`:

```yaml
spring:
  application:
    name: dbmgr
  servlet:
    multipart:
      file-size-threshold: 0B
      location: /work/uploads
      max-file-size: 1GB
      max-request-size: 1GB

management:
  endpoints:
    web:
      exposure:
        include: health
  endpoint:
    health:
      probes:
        enabled: true

dbmgr:
  mariadb:
    host: mariadb
    port: 3306
    admin-username: root
    admin-password: ${MARIADB_ADMIN_PASSWORD:}
  mongodb:
    host: mongodb
    port: 27017
    admin-username: root
    admin-password: ${MONGO_ADMIN_PASSWORD:}
    auth-database: admin
  restore:
    work-dir: /work/uploads
    timeout: 30m
    concurrency: 1
    queue-capacity: 10
    job-retention: 24h
  auth:
    username: ${API_USERNAME:admin}
    password-hash: ${API_PASSWORD_BCRYPT:{noop}changeme}
```

- [ ] **Step 6: Add a test profile that avoids the container-only paths**

Create `src/test/resources/application.yml`:

```yaml
spring:
  servlet:
    multipart:
      location: ${java.io.tmpdir}/dbmgr-test-uploads

dbmgr:
  restore:
    work-dir: ${java.io.tmpdir}/dbmgr-test-uploads
  auth:
    username: test-user
    password-hash: "{noop}test-password"
```

`{noop}` is a real `DelegatingPasswordEncoder` prefix, so tests exercise the same encoder wiring as production without needing a hard-coded bcrypt hash. Production must use a `{bcrypt}` value.

- [ ] **Step 7: Run test to verify it passes**

Run: `mvn -q test -Dtest=DbManagerApplicationTest`
Expected: PASS — Spring context starts with no DataSource configured.

- [ ] **Step 8: Commit**

```bash
git add pom.xml src/main/java src/main/resources src/test
git commit -m "feat: scaffold Spring Boot 4.1 project skeleton"
```

---

## Task 2: Configuration properties binding

**Files:**
- Create: `src/main/java/com/example/dbmgr/config/MariaDbProperties.java`
- Create: `src/main/java/com/example/dbmgr/config/MongoDbProperties.java`
- Create: `src/main/java/com/example/dbmgr/config/RestoreProperties.java`
- Create: `src/main/java/com/example/dbmgr/config/AuthProperties.java`
- Test: `src/test/java/com/example/dbmgr/config/PropertiesBindingTest.java`

**Interfaces:**
- Consumes: `@ConfigurationPropertiesScan` on `DbManagerApplication` (Task 1)
- Produces: four injectable records —
  - `MariaDbProperties(String host, int port, String adminUsername, String adminPassword)`
  - `MongoDbProperties(String host, int port, String adminUsername, String adminPassword, String authDatabase)`
  - `RestoreProperties(Path workDir, Duration timeout, int concurrency, int queueCapacity, Duration jobRetention)`
  - `AuthProperties(String username, String passwordHash)`

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/config/PropertiesBindingTest.java`:

```java
package com.example.dbmgr.config;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.context.ConfigurationPropertiesAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

class PropertiesBindingTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(org.springframework.boot.autoconfigure.AutoConfigurations
                    .of(ConfigurationPropertiesAutoConfiguration.class))
            .withUserConfiguration(TestConfig.class);

    @Configuration
    @EnableConfigurationProperties({
            MariaDbProperties.class, MongoDbProperties.class,
            RestoreProperties.class, AuthProperties.class})
    static class TestConfig {
    }

    @Test
    void bindsMariaDbProperties() {
        runner.withPropertyValues(
                "dbmgr.mariadb.host=mariadb.myns.svc.cluster.local",
                "dbmgr.mariadb.port=3306",
                "dbmgr.mariadb.admin-username=root",
                "dbmgr.mariadb.admin-password=s3cret"
        ).run(context -> {
            MariaDbProperties props = context.getBean(MariaDbProperties.class);
            assertThat(props.host()).isEqualTo("mariadb.myns.svc.cluster.local");
            assertThat(props.port()).isEqualTo(3306);
            assertThat(props.adminUsername()).isEqualTo("root");
            assertThat(props.adminPassword()).isEqualTo("s3cret");
        });
    }

    @Test
    void bindsMongoDbPropertiesIncludingAuthDatabase() {
        runner.withPropertyValues(
                "dbmgr.mongodb.host=mongodb",
                "dbmgr.mongodb.port=27017",
                "dbmgr.mongodb.admin-username=root",
                "dbmgr.mongodb.admin-password=s3cret",
                "dbmgr.mongodb.auth-database=admin"
        ).run(context -> {
            MongoDbProperties props = context.getBean(MongoDbProperties.class);
            assertThat(props.authDatabase()).isEqualTo("admin");
            assertThat(props.port()).isEqualTo(27017);
        });
    }

    @Test
    void bindsRestorePropertiesWithDurationsAndPath() {
        runner.withPropertyValues(
                "dbmgr.restore.work-dir=/work/uploads",
                "dbmgr.restore.timeout=30m",
                "dbmgr.restore.concurrency=1",
                "dbmgr.restore.queue-capacity=10",
                "dbmgr.restore.job-retention=24h"
        ).run(context -> {
            RestoreProperties props = context.getBean(RestoreProperties.class);
            assertThat(props.workDir()).isEqualTo(Path.of("/work/uploads"));
            assertThat(props.timeout()).isEqualTo(Duration.ofMinutes(30));
            assertThat(props.concurrency()).isEqualTo(1);
            assertThat(props.queueCapacity()).isEqualTo(10);
            assertThat(props.jobRetention()).isEqualTo(Duration.ofHours(24));
        });
    }

    @Test
    void bindsAuthProperties() {
        runner.withPropertyValues(
                "dbmgr.auth.username=admin",
                "dbmgr.auth.password-hash={noop}pw"
        ).run(context -> {
            AuthProperties props = context.getBean(AuthProperties.class);
            assertThat(props.username()).isEqualTo("admin");
            assertThat(props.passwordHash()).isEqualTo("{noop}pw");
        });
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=PropertiesBindingTest`
Expected: FAIL — compilation error, `MariaDbProperties` and the other three types do not exist.

- [ ] **Step 3: Write the four properties records**

Create `src/main/java/com/example/dbmgr/config/MariaDbProperties.java`:

```java
package com.example.dbmgr.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dbmgr.mariadb")
public record MariaDbProperties(
        String host,
        int port,
        String adminUsername,
        String adminPassword
) {
}
```

Create `src/main/java/com/example/dbmgr/config/MongoDbProperties.java`:

```java
package com.example.dbmgr.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dbmgr.mongodb")
public record MongoDbProperties(
        String host,
        int port,
        String adminUsername,
        String adminPassword,
        String authDatabase
) {
}
```

Create `src/main/java/com/example/dbmgr/config/RestoreProperties.java`:

```java
package com.example.dbmgr.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;
import java.time.Duration;

@ConfigurationProperties(prefix = "dbmgr.restore")
public record RestoreProperties(
        Path workDir,
        Duration timeout,
        int concurrency,
        int queueCapacity,
        Duration jobRetention
) {
}
```

Create `src/main/java/com/example/dbmgr/config/AuthProperties.java`:

```java
package com.example.dbmgr.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dbmgr.auth")
public record AuthProperties(
        String username,
        String passwordHash
) {
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn -q test -Dtest=PropertiesBindingTest`
Expected: PASS — all four binding tests green.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/dbmgr/config src/test/java/com/example/dbmgr/config
git commit -m "feat: add configuration properties for database targets, restore, and auth"
```

---

## Task 3: Basic Auth security configuration

**Files:**
- Create: `src/main/java/com/example/dbmgr/config/SecurityConfig.java`
- Test: `src/test/java/com/example/dbmgr/config/SecurityConfigTest.java`

**Interfaces:**
- Consumes: `AuthProperties` (Task 2)
- Produces: a `SecurityFilterChain` bean that permits `/actuator/health/**` anonymously and requires HTTP Basic authentication for everything else; a `PasswordEncoder` bean created via `PasswordEncoderFactories.createDelegatingPasswordEncoder()` so `{noop}` and `{bcrypt}` prefixes both work.

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/config/SecurityConfigTest.java`:

```java
package com.example.dbmgr.config;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.httpBasic;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest
@AutoConfigureMockMvc
class SecurityConfigTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    void healthProbeIsReachableWithoutCredentials() throws Exception {
        mockMvc.perform(get("/actuator/health/liveness"))
                .andExpect(status().isOk());
    }

    @Test
    void apiRejectsAnonymousRequestsWith401() throws Exception {
        mockMvc.perform(get("/api/v1/mariadb/databases"))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void apiRejectsWrongPasswordWith401() throws Exception {
        mockMvc.perform(get("/api/v1/mariadb/databases")
                        .with(httpBasic("test-user", "wrong-password")))
                .andExpect(status().isUnauthorized());
    }

    /**
     * No controller exists yet, so a successful authentication surfaces as 404 rather than
     * 200. That is exactly the signal we want: 404 proves the request got past the security
     * filter chain, whereas 401 would prove it did not.
     */
    @Test
    void apiAcceptsValidCredentialsAndReachesTheDispatcher() throws Exception {
        mockMvc.perform(get("/api/v1/mariadb/databases")
                        .with(httpBasic("test-user", "test-password")))
                .andExpect(status().isNotFound());
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=SecurityConfigTest`
Expected: FAIL — Spring Security's default configuration secures `/actuator/health/**` too, so `healthProbeIsReachableWithoutCredentials` fails with 401, and the valid-credentials test fails because the generated default user is not `test-user`.

- [ ] **Step 3: Write the security configuration**

Create `src/main/java/com/example/dbmgr/config/SecurityConfig.java`:

```java
package com.example.dbmgr.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.security.config.Customizer;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configuration.EnableWebSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.core.userdetails.UserDetailsService;
import org.springframework.security.crypto.factory.PasswordEncoderFactories;
import org.springframework.security.crypto.password.PasswordEncoder;
import org.springframework.security.provisioning.InMemoryUserDetailsManager;
import org.springframework.security.web.SecurityFilterChain;

@Configuration
@EnableWebSecurity
public class SecurityConfig {

    @Bean
    SecurityFilterChain apiFilterChain(HttpSecurity http) throws Exception {
        return http
                .csrf(csrf -> csrf.disable())
                .sessionManagement(session ->
                        session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .authorizeHttpRequests(auth -> auth
                        .requestMatchers("/actuator/health/**").permitAll()
                        .anyRequest().authenticated())
                .httpBasic(Customizer.withDefaults())
                .build();
    }

    /**
     * The password is supplied already encoded, prefixed with the encoder id — {bcrypt} in
     * production, {noop} in tests. The service therefore never holds the plaintext.
     */
    @Bean
    UserDetailsService userDetailsService(AuthProperties properties) {
        UserDetails user = User.withUsername(properties.username())
                .password(properties.passwordHash())
                .roles("ADMIN")
                .build();
        return new InMemoryUserDetailsManager(user);
    }

    @Bean
    PasswordEncoder passwordEncoder() {
        return PasswordEncoderFactories.createDelegatingPasswordEncoder();
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn -q test -Dtest=SecurityConfigTest`
Expected: PASS — all four tests green.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/dbmgr/config/SecurityConfig.java src/test/java/com/example/dbmgr/config/SecurityConfigTest.java
git commit -m "feat: add HTTP Basic authentication with health probe passthrough"
```

---

## Task 4: Database type, name validation, and credential generation

**Files:**
- Create: `src/main/java/com/example/dbmgr/provider/DbType.java`
- Create: `src/main/java/com/example/dbmgr/core/DatabaseNameValidator.java`
- Create: `src/main/java/com/example/dbmgr/core/CredentialGenerator.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/InvalidDatabaseNameException.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/UnknownDbTypeException.java`
- Test: `src/test/java/com/example/dbmgr/provider/DbTypeTest.java`
- Test: `src/test/java/com/example/dbmgr/core/DatabaseNameValidatorTest.java`
- Test: `src/test/java/com/example/dbmgr/core/CredentialGeneratorTest.java`

**Interfaces:**
- Consumes: nothing
- Produces:
  - `enum DbType { MARIADB, MONGODB }` with `String pathValue()` and `static DbType fromPath(String)`
  - `DatabaseNameValidator.requireValid(String name)` (static, throws `InvalidDatabaseNameException`) and `DatabaseNameValidator.isValid(String)` returning `boolean`
  - `CredentialGenerator` Spring bean with `String generatePassword()`
  - `InvalidDatabaseNameException(String name)` exposing `String name()`
  - `UnknownDbTypeException(String value)` exposing `String value()`

- [ ] **Step 1: Write the failing tests**

Create `src/test/java/com/example/dbmgr/provider/DbTypeTest.java`:

```java
package com.example.dbmgr.provider;

import com.example.dbmgr.core.exception.UnknownDbTypeException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DbTypeTest {

    @Test
    void resolvesKnownPathValues() {
        assertThat(DbType.fromPath("mariadb")).isEqualTo(DbType.MARIADB);
        assertThat(DbType.fromPath("mongodb")).isEqualTo(DbType.MONGODB);
    }

    @Test
    void exposesPathValue() {
        assertThat(DbType.MARIADB.pathValue()).isEqualTo("mariadb");
        assertThat(DbType.MONGODB.pathValue()).isEqualTo("mongodb");
    }

    /** Path segments are matched exactly; the API contract uses lowercase only. */
    @Test
    void rejectsDifferentCasing() {
        assertThatThrownBy(() -> DbType.fromPath("MariaDB"))
                .isInstanceOf(UnknownDbTypeException.class);
    }

    @Test
    void rejectsUnknownValue() {
        assertThatThrownBy(() -> DbType.fromPath("postgres"))
                .isInstanceOf(UnknownDbTypeException.class)
                .hasMessageContaining("postgres");
    }
}
```

Create `src/test/java/com/example/dbmgr/core/DatabaseNameValidatorTest.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.core.exception.InvalidDatabaseNameException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatabaseNameValidatorTest {

    @ParameterizedTest
    @ValueSource(strings = {"orders", "a", "Orders_2026", "A_b_9", "z9"})
    void acceptsNamesMatchingTheWhitelist(String name) {
        assertThat(DatabaseNameValidator.isValid(name)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "9orders",        // must start with a letter
            "_orders",        // must start with a letter
            "-orders",        // leading hyphen would be parsed as a CLI flag
            "my-db",          // hyphens are not permitted
            "my db",          // whitespace
            "my`db",          // backtick would break identifier quoting
            "my'db",          // quote
            "my;db",          // statement separator
            "my.db",          // namespace separator
            "my/db",          // forbidden by MongoDB
            "my$db"           // forbidden by MongoDB
    })
    void rejectsNamesOutsideTheWhitelist(String name) {
        assertThat(DatabaseNameValidator.isValid(name)).isFalse();
    }

    @ParameterizedTest
    @NullAndEmptySource
    void rejectsNullAndEmpty(String name) {
        assertThat(DatabaseNameValidator.isValid(name)).isFalse();
    }

    @Test
    void acceptsExactlyBoundaryLength() {
        String sixtyFour = "a".repeat(64);
        assertThat(DatabaseNameValidator.isValid(sixtyFour)).isTrue();
    }

    @Test
    void rejectsOneCharacterOverTheLimit() {
        String sixtyFive = "a".repeat(65);
        assertThat(DatabaseNameValidator.isValid(sixtyFive)).isFalse();
    }

    @Test
    void requireValidThrowsForInvalidName() {
        assertThatThrownBy(() -> DatabaseNameValidator.requireValid("my-db"))
                .isInstanceOf(InvalidDatabaseNameException.class)
                .hasMessageContaining("my-db");
    }

    @Test
    void requireValidReturnsQuietlyForValidName() {
        DatabaseNameValidator.requireValid("orders");
    }
}
```

Create `src/test/java/com/example/dbmgr/core/CredentialGeneratorTest.java`:

```java
package com.example.dbmgr.core;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class CredentialGeneratorTest {

    private final CredentialGenerator generator = new CredentialGenerator();

    @Test
    void generatesPasswordOfExactlyThirtyTwoCharacters() {
        assertThat(generator.generatePassword()).hasSize(32);
    }

    /**
     * Symbols are excluded on purpose: passwords are embedded directly into SQL string
     * literals and MongoDB URIs, and an alphanumeric-only charset needs no escaping.
     */
    @Test
    void generatesAlphanumericPasswordsOnly() {
        for (int i = 0; i < 200; i++) {
            assertThat(generator.generatePassword()).matches("^[A-Za-z0-9]{32}$");
        }
    }

    @Test
    void generatesDistinctPasswords() {
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 500; i++) {
            seen.add(generator.generatePassword());
        }
        assertThat(seen).hasSize(500);
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `mvn -q test -Dtest='DbTypeTest,DatabaseNameValidatorTest,CredentialGeneratorTest'`
Expected: FAIL — compilation errors; none of `DbType`, `DatabaseNameValidator`, `CredentialGenerator` exist.

- [ ] **Step 3: Write the exceptions**

Create `src/main/java/com/example/dbmgr/core/exception/InvalidDatabaseNameException.java`:

```java
package com.example.dbmgr.core.exception;

public class InvalidDatabaseNameException extends RuntimeException {

    private final String name;

    public InvalidDatabaseNameException(String name) {
        super("Invalid database name '" + name
                + "'. Names must match ^[a-zA-Z][a-zA-Z0-9_]{0,63}$ "
                + "(letter first, then letters, digits, or underscores, max 64 characters).");
        this.name = name;
    }

    public String name() {
        return name;
    }
}
```

Create `src/main/java/com/example/dbmgr/core/exception/UnknownDbTypeException.java`:

```java
package com.example.dbmgr.core.exception;

public class UnknownDbTypeException extends RuntimeException {

    private final String value;

    public UnknownDbTypeException(String value) {
        super("Unknown database type '" + value + "'. Supported values are 'mariadb' and 'mongodb'.");
        this.value = value;
    }

    public String value() {
        return value;
    }
}
```

- [ ] **Step 4: Write DbType**

Create `src/main/java/com/example/dbmgr/provider/DbType.java`:

```java
package com.example.dbmgr.provider;

import com.example.dbmgr.core.exception.UnknownDbTypeException;

import java.util.Arrays;

public enum DbType {

    MARIADB("mariadb"),
    MONGODB("mongodb");

    private final String pathValue;

    DbType(String pathValue) {
        this.pathValue = pathValue;
    }

    public String pathValue() {
        return pathValue;
    }

    public static DbType fromPath(String value) {
        return Arrays.stream(values())
                .filter(type -> type.pathValue.equals(value))
                .findFirst()
                .orElseThrow(() -> new UnknownDbTypeException(value));
    }
}
```

- [ ] **Step 5: Write DatabaseNameValidator**

Create `src/main/java/com/example/dbmgr/core/DatabaseNameValidator.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.core.exception.InvalidDatabaseNameException;

import java.util.regex.Pattern;

/**
 * Database and user names cannot be bound as JDBC parameters, so a whitelist is the only
 * reliable defence. Requiring a leading letter additionally prevents a name from being
 * parsed as a command-line flag when it is passed to the mariadb / mongorestore binaries.
 */
public final class DatabaseNameValidator {

    private static final Pattern PATTERN = Pattern.compile("^[a-zA-Z][a-zA-Z0-9_]{0,63}$");

    private DatabaseNameValidator() {
    }

    public static boolean isValid(String name) {
        return name != null && PATTERN.matcher(name).matches();
    }

    public static void requireValid(String name) {
        if (!isValid(name)) {
            throw new InvalidDatabaseNameException(name);
        }
    }
}
```

- [ ] **Step 6: Write CredentialGenerator**

Create `src/main/java/com/example/dbmgr/core/CredentialGenerator.java`:

```java
package com.example.dbmgr.core;

import org.springframework.stereotype.Component;

import java.security.SecureRandom;

@Component
public class CredentialGenerator {

    private static final String ALPHABET =
            "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    private static final int PASSWORD_LENGTH = 32;

    private final SecureRandom random = new SecureRandom();

    public String generatePassword() {
        StringBuilder builder = new StringBuilder(PASSWORD_LENGTH);
        for (int i = 0; i < PASSWORD_LENGTH; i++) {
            builder.append(ALPHABET.charAt(random.nextInt(ALPHABET.length())));
        }
        return builder.toString();
    }
}
```

- [ ] **Step 7: Run tests to verify they pass**

Run: `mvn -q test -Dtest='DbTypeTest,DatabaseNameValidatorTest,CredentialGeneratorTest'`
Expected: PASS — all tests green.

- [ ] **Step 8: Commit**

```bash
git add src/main/java/com/example/dbmgr/provider src/main/java/com/example/dbmgr/core src/test/java/com/example/dbmgr/provider src/test/java/com/example/dbmgr/core
git commit -m "feat: add DbType, database name whitelist, and credential generator"
```

---

## Task 5: Counting input stream

**Files:**
- Create: `src/main/java/com/example/dbmgr/process/CountingInputStream.java`
- Test: `src/test/java/com/example/dbmgr/process/CountingInputStreamTest.java`

**Interfaces:**
- Consumes: nothing
- Produces: `CountingInputStream(InputStream delegate)` with `long getCount()`. The count is backed by an `AtomicLong` so a progress-reporting thread can read it while the feeding thread writes it.

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/process/CountingInputStreamTest.java`:

```java
package com.example.dbmgr.process;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class CountingInputStreamTest {

    @Test
    void startsAtZero() {
        CountingInputStream stream = new CountingInputStream(new ByteArrayInputStream(new byte[10]));
        assertThat(stream.getCount()).isZero();
    }

    @Test
    void countsSingleByteReads() throws IOException {
        byte[] data = "abc".getBytes(StandardCharsets.UTF_8);
        try (CountingInputStream stream = new CountingInputStream(new ByteArrayInputStream(data))) {
            assertThat(stream.read()).isEqualTo('a');
            assertThat(stream.read()).isEqualTo('b');
            assertThat(stream.getCount()).isEqualTo(2);
        }
    }

    @Test
    void doesNotCountTheEndOfStreamMarker() throws IOException {
        try (CountingInputStream stream = new CountingInputStream(new ByteArrayInputStream(new byte[0]))) {
            assertThat(stream.read()).isEqualTo(-1);
            assertThat(stream.getCount()).isZero();
        }
    }

    @Test
    void countsBulkReads() throws IOException {
        byte[] data = new byte[5000];
        try (CountingInputStream stream = new CountingInputStream(new ByteArrayInputStream(data))) {
            assertThat(stream.readAllBytes()).hasSize(5000);
            assertThat(stream.getCount()).isEqualTo(5000);
        }
    }

    @Test
    void countIsVisibleFromAnotherThread() throws Exception {
        byte[] data = new byte[1024];
        CountingInputStream stream = new CountingInputStream(new ByteArrayInputStream(data));
        CountDownLatch consumed = new CountDownLatch(1);

        Thread reader = new Thread(() -> {
            try {
                stream.readAllBytes();
                consumed.countDown();
            } catch (IOException e) {
                throw new UncheckedIOExceptionWrapper(e);
            }
        });
        reader.start();

        assertThat(consumed.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(stream.getCount()).isEqualTo(1024);
        stream.close();
    }

    private static final class UncheckedIOExceptionWrapper extends RuntimeException {
        UncheckedIOExceptionWrapper(IOException cause) {
            super(cause);
        }
    }

    @Test
    void delegatesCloseToWrappedStream() throws IOException {
        CloseTrackingStream delegate = new CloseTrackingStream();
        new CountingInputStream(delegate).close();
        assertThat(delegate.closed).isTrue();
    }

    private static final class CloseTrackingStream extends InputStream {
        private boolean closed;

        @Override
        public int read() {
            return -1;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=CountingInputStreamTest`
Expected: FAIL — compilation error, `CountingInputStream` does not exist.

- [ ] **Step 3: Write the implementation**

Create `src/main/java/com/example/dbmgr/process/CountingInputStream.java`:

```java
package com.example.dbmgr.process;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Counts bytes pulled from the delegate. The counter is atomic because the restore engine
 * polls it from a separate progress-reporting thread while the feeding thread advances it.
 *
 * skip() is deliberately not instrumented — the restore path never skips, and counting
 * skipped bytes as transferred would overstate progress.
 */
public class CountingInputStream extends FilterInputStream {

    private final AtomicLong count = new AtomicLong();

    public CountingInputStream(InputStream delegate) {
        super(delegate);
    }

    @Override
    public int read() throws IOException {
        int value = in.read();
        if (value != -1) {
            count.incrementAndGet();
        }
        return value;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        int read = in.read(buffer, offset, length);
        if (read > 0) {
            count.addAndGet(read);
        }
        return read;
    }

    public long getCount() {
        return count.get();
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn -q test -Dtest=CountingInputStreamTest`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/dbmgr/process src/test/java/com/example/dbmgr/process
git commit -m "feat: add counting input stream for restore progress tracking"
```

---

## Task 6: Backup inspector

**Files:**
- Create: `src/main/java/com/example/dbmgr/core/BackupInspector.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/InvalidBackupException.java`
- Test: `src/test/java/com/example/dbmgr/testsupport/BackupFixtures.java`
- Test: `src/test/java/com/example/dbmgr/core/BackupInspectorTest.java`

**Interfaces:**
- Consumes: nothing
- Produces:
  - `BackupInspector.isGzip(Path file)` returning `boolean`
  - `BackupInspector.containsDatabaseLevelStatements(Path gzipFile)` returning `boolean`
  - `InvalidBackupException(String message)` — thrown by callers, not by the inspector itself
  - Test helper `BackupFixtures.gzipOf(Path target, String content)` and `BackupFixtures.plainOf(Path target, String content)`, reused by later tasks

- [ ] **Step 1: Write the test fixture helper**

Create `src/test/java/com/example/dbmgr/testsupport/BackupFixtures.java`:

```java
package com.example.dbmgr.testsupport;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.zip.GZIPOutputStream;

public final class BackupFixtures {

    private BackupFixtures() {
    }

    /** Writes {@code content} to {@code target} compressed with gzip. */
    public static Path gzipOf(Path target, String content) throws IOException {
        try (OutputStream out = Files.newOutputStream(target);
             GZIPOutputStream gzip = new GZIPOutputStream(out)) {
            gzip.write(content.getBytes(StandardCharsets.UTF_8));
        }
        return target;
    }

    /** Writes {@code content} to {@code target} uncompressed. */
    public static Path plainOf(Path target, String content) throws IOException {
        Files.writeString(target, content, StandardCharsets.UTF_8);
        return target;
    }
}
```

- [ ] **Step 2: Write the failing test**

Create `src/test/java/com/example/dbmgr/core/BackupInspectorTest.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.testsupport.BackupFixtures;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class BackupInspectorTest {

    @TempDir
    Path tempDir;

    @Test
    void detectsGzipFile() throws IOException {
        Path file = BackupFixtures.gzipOf(tempDir.resolve("dump.sql.gz"), "CREATE TABLE t (id INT);");
        assertThat(BackupInspector.isGzip(file)).isTrue();
    }

    @Test
    void rejectsPlainTextFile() throws IOException {
        Path file = BackupFixtures.plainOf(tempDir.resolve("dump.sql"), "CREATE TABLE t (id INT);");
        assertThat(BackupInspector.isGzip(file)).isFalse();
    }

    /** A misleading extension must not fool the check — detection is by magic bytes. */
    @Test
    void rejectsPlainTextFileNamedAsGzip() throws IOException {
        Path file = BackupFixtures.plainOf(tempDir.resolve("dump.sql.gz"), "CREATE TABLE t (id INT);");
        assertThat(BackupInspector.isGzip(file)).isFalse();
    }

    @Test
    void treatsEmptyFileAsNotGzip() throws IOException {
        Path file = Files.createFile(tempDir.resolve("empty.gz"));
        assertThat(BackupInspector.isGzip(file)).isFalse();
    }

    @Test
    void acceptsTableOnlyDump() throws IOException {
        Path file = BackupFixtures.gzipOf(tempDir.resolve("ok.sql.gz"), """
                -- MariaDB dump
                DROP TABLE IF EXISTS `orders`;
                CREATE TABLE `orders` (`id` INT NOT NULL);
                INSERT INTO `orders` VALUES (1),(2),(3);
                """);
        assertThat(BackupInspector.containsDatabaseLevelStatements(file)).isFalse();
    }

    @Test
    void detectsUseStatement() throws IOException {
        Path file = BackupFixtures.gzipOf(tempDir.resolve("use.sql.gz"), """
                -- MariaDB dump
                USE `legacy`;
                CREATE TABLE `orders` (`id` INT NOT NULL);
                """);
        assertThat(BackupInspector.containsDatabaseLevelStatements(file)).isTrue();
    }

    @Test
    void detectsCreateDatabaseWithVersionedComment() throws IOException {
        Path file = BackupFixtures.gzipOf(tempDir.resolve("createdb.sql.gz"), """
                -- MariaDB dump
                CREATE DATABASE /*!32312 IF NOT EXISTS*/ `legacy`;
                """);
        assertThat(BackupInspector.containsDatabaseLevelStatements(file)).isTrue();
    }

    @Test
    void detectsStatementRegardlessOfCase() throws IOException {
        Path file = BackupFixtures.gzipOf(tempDir.resolve("lower.sql.gz"), """
                use `legacy`;
                """);
        assertThat(BackupInspector.containsDatabaseLevelStatements(file)).isTrue();
    }

    /** mysqldump writes the database name into a comment header; that must not trigger. */
    @Test
    void ignoresCommentLinesMentioningTheDatabase() throws IOException {
        Path file = BackupFixtures.gzipOf(tempDir.resolve("comment.sql.gz"), """
                --
                -- Current Database: `legacy`
                -- USE `legacy`;
                --
                CREATE TABLE `orders` (`id` INT NOT NULL);
                """);
        assertThat(BackupInspector.containsDatabaseLevelStatements(file)).isFalse();
    }

    /**
     * Only the first 64 KB is scanned. mysqldump always emits database-level statements at
     * the top of each database block, so this bound is safe — this test locks the behaviour
     * in so a future reader knows it is deliberate, not an oversight.
     */
    @Test
    void doesNotScanBeyondSixtyFourKilobytes() throws IOException {
        String padding = "INSERT INTO `orders` VALUES (1);\n".repeat(4000);
        Path file = BackupFixtures.gzipOf(tempDir.resolve("late.sql.gz"),
                padding + "USE `legacy`;\n");
        assertThat(padding.length()).isGreaterThan(64 * 1024);
        assertThat(BackupInspector.containsDatabaseLevelStatements(file)).isFalse();
    }
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `mvn -q test -Dtest=BackupInspectorTest`
Expected: FAIL — compilation error, `BackupInspector` does not exist.

- [ ] **Step 4: Write the exception**

Create `src/main/java/com/example/dbmgr/core/exception/InvalidBackupException.java`:

```java
package com.example.dbmgr.core.exception;

public class InvalidBackupException extends RuntimeException {

    public InvalidBackupException(String message) {
        super(message);
    }
}
```

- [ ] **Step 5: Write the inspector**

Create `src/main/java/com/example/dbmgr/core/BackupInspector.java`:

```java
package com.example.dbmgr.core;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;
import java.util.zip.GZIPInputStream;

/**
 * Pure inspection of an uploaded backup file. No side effects beyond reading.
 */
public final class BackupInspector {

    private static final int GZIP_BYTE_1 = 0x1f;
    private static final int GZIP_BYTE_2 = 0x8b;
    private static final int SCAN_LIMIT_BYTES = 64 * 1024;

    private static final Pattern DATABASE_LEVEL_STATEMENT =
            Pattern.compile("^\\s*(USE\\s|CREATE\\s+DATABASE\\b)", Pattern.CASE_INSENSITIVE);

    private BackupInspector() {
    }

    /** True when the file starts with the gzip magic bytes 1f 8b. */
    public static boolean isGzip(Path file) throws IOException {
        try (InputStream in = Files.newInputStream(file)) {
            int first = in.read();
            int second = in.read();
            return first == GZIP_BYTE_1 && second == GZIP_BYTE_2;
        }
    }

    /**
     * True when the first 64 KB of the decompressed SQL contains a USE or CREATE DATABASE
     * statement. Such a dump (produced by mysqldump --databases) would silently override the
     * requested target database name, so callers must reject it.
     *
     * Lines beginning with -- or /* are treated as comments and skipped.
     */
    public static boolean containsDatabaseLevelStatements(Path gzipFile) throws IOException {
        String head = readDecompressedHead(gzipFile);
        for (String line : head.split("\n", -1)) {
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith("--") || trimmed.startsWith("/*")) {
                continue;
            }
            if (DATABASE_LEVEL_STATEMENT.matcher(trimmed).find()) {
                return true;
            }
        }
        return false;
    }

    private static String readDecompressedHead(Path gzipFile) throws IOException {
        byte[] buffer = new byte[SCAN_LIMIT_BYTES];
        int filled = 0;
        try (InputStream raw = new BufferedInputStream(Files.newInputStream(gzipFile));
             GZIPInputStream gzip = new GZIPInputStream(raw)) {
            while (filled < buffer.length) {
                int read = gzip.read(buffer, filled, buffer.length - filled);
                if (read == -1) {
                    break;
                }
                filled += read;
            }
        }
        String head = new String(buffer, 0, filled, StandardCharsets.UTF_8);
        // Drop a trailing partial line so a statement cut in half is never half-matched.
        int lastNewline = head.lastIndexOf('\n');
        return filled == buffer.length && lastNewline >= 0 ? head.substring(0, lastNewline) : head;
    }
}
```

- [ ] **Step 6: Run test to verify it passes**

Run: `mvn -q test -Dtest=BackupInspectorTest`
Expected: PASS — all eleven assertions green.

- [ ] **Step 7: Commit**

```bash
git add src/main/java/com/example/dbmgr/core src/test/java/com/example/dbmgr/core src/test/java/com/example/dbmgr/testsupport
git commit -m "feat: add backup inspector for gzip and database-level statement checks"
```

---

## Task 7: Command runner

**Files:**
- Create: `src/main/java/com/example/dbmgr/process/CommandResult.java`
- Create: `src/main/java/com/example/dbmgr/process/CommandRunner.java`
- Test: `src/test/java/com/example/dbmgr/testsupport/FakeProcessMain.java`
- Test: `src/test/java/com/example/dbmgr/process/CommandRunnerTest.java`

**Interfaces:**
- Consumes: nothing
- Produces:
  - `record CommandResult(int exitCode, String stderrTail, boolean timedOut)` with `boolean isSuccess()`
  - `CommandRunner` Spring bean with `CommandResult run(List<String> command, InputStream stdin, Duration timeout) throws IOException, InterruptedException` — `stdin` may be `null`
  - `static String CommandRunner.maskForLogging(List<String> command)`
  - Test helper `FakeProcessMain.command(String... args)` returning a cross-platform `List<String>` that launches the current JVM

- [ ] **Step 1: Write the cross-platform fake subprocess**

Shell scripts would not run on a Windows development machine, so the test subprocess is the current JVM running a test-classpath main class.

Create `src/test/java/com/example/dbmgr/testsupport/FakeProcessMain.java`:

```java
package com.example.dbmgr.testsupport;

import java.io.OutputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * A deterministic stand-in for the mariadb / mongorestore binaries, used to exercise
 * CommandRunner without depending on either tool being installed.
 */
public final class FakeProcessMain {

    private FakeProcessMain() {
    }

    public static void main(String[] args) throws Exception {
        String mode = args.length > 0 ? args[0] : "success";
        switch (mode) {
            case "success" -> System.exit(0);
            case "fail" -> {
                System.err.print("boom: something went wrong");
                System.exit(3);
            }
            case "sleep" -> {
                Thread.sleep(Long.parseLong(args[1]));
                System.exit(0);
            }
            case "consume-stdin" -> {
                long total = System.in.transferTo(OutputStream.nullOutputStream());
                System.err.print("consumed=" + total);
                System.exit(0);
            }
            case "flood-stderr" -> {
                for (int i = 0; i < 2000; i++) {
                    System.err.print("X".repeat(100));
                }
                System.err.print("TAIL-MARKER");
                System.exit(0);
            }
            default -> System.exit(99);
        }
    }

    /** Builds the command line that runs {@link #main} in a fresh JVM. */
    public static List<String> command(String... args) {
        boolean windows = System.getProperty("os.name").toLowerCase().contains("win");
        Path java = Path.of(System.getProperty("java.home"), "bin", windows ? "java.exe" : "java");
        List<String> command = new ArrayList<>(List.of(
                java.toString(),
                "-cp", System.getProperty("java.class.path"),
                FakeProcessMain.class.getName()));
        command.addAll(List.of(args));
        return command;
    }
}
```

- [ ] **Step 2: Write the failing test**

Create `src/test/java/com/example/dbmgr/process/CommandRunnerTest.java`:

```java
package com.example.dbmgr.process;

import com.example.dbmgr.testsupport.FakeProcessMain;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class CommandRunnerTest {

    private final CommandRunner runner = new CommandRunner();
    private static final Duration GENEROUS = Duration.ofSeconds(60);

    @Test
    void reportsSuccessForZeroExitCode() throws Exception {
        CommandResult result = runner.run(FakeProcessMain.command("success"), null, GENEROUS);

        assertThat(result.exitCode()).isZero();
        assertThat(result.timedOut()).isFalse();
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    void capturesExitCodeAndStderrOnFailure() throws Exception {
        CommandResult result = runner.run(FakeProcessMain.command("fail"), null, GENEROUS);

        assertThat(result.exitCode()).isEqualTo(3);
        assertThat(result.isSuccess()).isFalse();
        assertThat(result.stderrTail()).contains("boom: something went wrong");
    }

    @Test
    void killsProcessThatOutlivesTheTimeout() throws Exception {
        CommandResult result = runner.run(
                FakeProcessMain.command("sleep", "30000"), null, Duration.ofMillis(500));

        assertThat(result.timedOut()).isTrue();
        assertThat(result.isSuccess()).isFalse();
    }

    @Test
    void feedsStdinToTheProcess() throws Exception {
        byte[] payload = new byte[4096];
        CommandResult result = runner.run(
                FakeProcessMain.command("consume-stdin"),
                new ByteArrayInputStream(payload),
                GENEROUS);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.stderrTail()).contains("consumed=4096");
    }

    @Test
    void truncatesStderrToTheTailLimit() throws Exception {
        CommandResult result = runner.run(FakeProcessMain.command("flood-stderr"), null, GENEROUS);

        assertThat(result.stderrTail()).hasSizeLessThanOrEqualTo(4096);
        assertThat(result.stderrTail()).endsWith("TAIL-MARKER");
    }

    @Test
    void masksUriArgumentsForLogging() {
        String masked = CommandRunner.maskForLogging(List.of(
                "mongorestore", "--uri=mongodb://root:s3cret@host:27017/?authSource=admin",
                "--archive", "--gzip"));

        assertThat(masked).doesNotContain("s3cret");
        assertThat(masked).contains("--uri=***");
        assertThat(masked).contains("--archive").contains("--gzip");
    }

    @Test
    void masksAnyArgumentMentioningPassword() {
        String masked = CommandRunner.maskForLogging(List.of("mariadb", "--password=s3cret"));

        assertThat(masked).doesNotContain("s3cret");
        assertThat(masked).contains("***");
    }
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `mvn -q test -Dtest=CommandRunnerTest`
Expected: FAIL — compilation error, `CommandRunner` and `CommandResult` do not exist.

- [ ] **Step 4: Write CommandResult**

Create `src/main/java/com/example/dbmgr/process/CommandResult.java`:

```java
package com.example.dbmgr.process;

public record CommandResult(int exitCode, String stderrTail, boolean timedOut) {

    public boolean isSuccess() {
        return exitCode == 0 && !timedOut;
    }
}
```

- [ ] **Step 5: Write CommandRunner**

Create `src/main/java/com/example/dbmgr/process/CommandRunner.java`:

```java
package com.example.dbmgr.process;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Runs an external binary, feeding it an optional stdin stream and collecting the tail of
 * its stderr. Standard output is discarded — neither mariadb nor mongorestore writes
 * anything on stdout that this service needs, and discarding removes the risk of the child
 * blocking on a full stdout pipe.
 */
@Component
public class CommandRunner {

    private static final Logger log = LoggerFactory.getLogger(CommandRunner.class);
    private static final int STDERR_TAIL_LIMIT = 4096;

    public CommandResult run(List<String> command, InputStream stdin, Duration timeout)
            throws IOException, InterruptedException {

        log.info("Executing: {}", maskForLogging(command));

        Process process = new ProcessBuilder(command)
                .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                .start();

        StringBuilder stderrTail = new StringBuilder();
        Thread stderrReader = Thread.ofVirtual().start(() -> collectStderr(process, stderrTail));
        Thread stdinWriter = Thread.ofVirtual().start(() -> feedStdin(process, stdin));

        boolean finished = process.waitFor(timeout.toMillis(), TimeUnit.MILLISECONDS);
        if (!finished) {
            log.warn("Command exceeded {} and will be terminated", timeout);
            process.destroyForcibly();
            process.waitFor();
        }

        stdinWriter.join();
        stderrReader.join();

        int exitCode = finished ? process.exitValue() : -1;
        return new CommandResult(exitCode, stderrTail.toString(), !finished);
    }

    private static void feedStdin(Process process, InputStream stdin) {
        try (OutputStream out = process.getOutputStream()) {
            if (stdin != null) {
                stdin.transferTo(out);
            }
        } catch (IOException e) {
            // The child may exit before consuming everything; a broken pipe here is normal
            // and the real diagnosis comes from the exit code and stderr.
            log.debug("Stopped feeding stdin: {}", e.getMessage());
        }
    }

    private static void collectStderr(Process process, StringBuilder tail) {
        try (InputStream err = process.getErrorStream()) {
            byte[] buffer = new byte[8192];
            int read;
            while ((read = err.read(buffer)) != -1) {
                synchronized (tail) {
                    tail.append(new String(buffer, 0, read, StandardCharsets.UTF_8));
                    int overflow = tail.length() - STDERR_TAIL_LIMIT;
                    if (overflow > 0) {
                        tail.delete(0, overflow);
                    }
                }
            }
        } catch (IOException e) {
            log.debug("Stopped reading stderr: {}", e.getMessage());
        }
    }

    /** Renders a command for logging with any secret-bearing argument replaced by ***. */
    public static String maskForLogging(List<String> command) {
        return command.stream().map(CommandRunner::maskArgument).collect(Collectors.joining(" "));
    }

    private static String maskArgument(String argument) {
        if (argument.startsWith("--uri=")) {
            return "--uri=***";
        }
        if (argument.toLowerCase().contains("password")) {
            return "***";
        }
        return argument;
    }
}
```

- [ ] **Step 6: Run test to verify it passes**

Run: `mvn -q test -Dtest=CommandRunnerTest`
Expected: PASS — all seven tests green.

- [ ] **Step 7: Commit**

```bash
git add src/main/java/com/example/dbmgr/process src/test/java/com/example/dbmgr/process src/test/java/com/example/dbmgr/testsupport
git commit -m "feat: add external command runner with timeout, stderr tail, and secret masking"
```

---

## Task 8: Restore job model and registry

**Files:**
- Create: `src/main/java/com/example/dbmgr/job/JobStatus.java`
- Create: `src/main/java/com/example/dbmgr/job/RestoreJob.java`
- Create: `src/main/java/com/example/dbmgr/job/JobRegistry.java`
- Create: `src/main/java/com/example/dbmgr/job/JobCleanupTask.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/JobNotFoundException.java`
- Test: `src/test/java/com/example/dbmgr/job/JobRegistryTest.java`
- Test: `src/test/java/com/example/dbmgr/job/JobCleanupTaskTest.java`

**Interfaces:**
- Consumes: `DbType` (Task 4), `RestoreProperties` (Task 2)
- Produces:
  - `enum JobStatus { PENDING, RUNNING, SUCCEEDED, FAILED }` with `boolean isFinished()`
  - `record RestoreJob(String jobId, DbType dbType, String databaseName, JobStatus status, long totalBytes, long bytesSent, Instant createdAt, Instant startedAt, Instant finishedAt, String error)` with `double progressPercent()`
  - `JobRegistry` bean with `RestoreJob create(DbType, String, long)`, `Optional<RestoreJob> find(String)`, `RestoreJob require(String)`, `Optional<RestoreJob> findLatestFor(DbType, String)`, `boolean hasRunningJobFor(DbType, String)`, `void markRunning(String)`, `void updateProgress(String, long)`, `void markSucceeded(String)`, `void markFailed(String, String)`, `void remove(String)`, `int purgeFinishedBefore(Instant)`
  - `JobNotFoundException(String jobId)`

- [ ] **Step 1: Write the failing registry test**

Create `src/test/java/com/example/dbmgr/job/JobRegistryTest.java`:

```java
package com.example.dbmgr.job;

import com.example.dbmgr.core.exception.JobNotFoundException;
import com.example.dbmgr.provider.DbType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobRegistryTest {

    private static final Instant T0 = Instant.parse("2026-08-05T10:00:00Z");

    private MutableClock clock;
    private JobRegistry registry;

    @BeforeEach
    void setUp() {
        clock = new MutableClock(T0);
        registry = new JobRegistry(clock);
    }

    @Test
    void createdJobStartsPendingWithNoProgress() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 1000L);

        assertThat(job.jobId()).isNotBlank();
        assertThat(job.status()).isEqualTo(JobStatus.PENDING);
        assertThat(job.totalBytes()).isEqualTo(1000L);
        assertThat(job.bytesSent()).isZero();
        assertThat(job.createdAt()).isEqualTo(T0);
        assertThat(job.startedAt()).isNull();
        assertThat(job.finishedAt()).isNull();
        assertThat(job.error()).isNull();
    }

    @Test
    void createdJobsGetDistinctIdentifiers() {
        String first = registry.create(DbType.MARIADB, "a", 1L).jobId();
        String second = registry.create(DbType.MARIADB, "b", 1L).jobId();

        assertThat(first).isNotEqualTo(second);
    }

    @Test
    void findReturnsEmptyForUnknownJob() {
        assertThat(registry.find("no-such-job")).isEmpty();
    }

    @Test
    void requireThrowsForUnknownJob() {
        assertThatThrownBy(() -> registry.require("no-such-job"))
                .isInstanceOf(JobNotFoundException.class)
                .hasMessageContaining("no-such-job");
    }

    @Test
    void markRunningStampsStartTime() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 1000L);
        clock.advance(Duration.ofSeconds(5));

        registry.markRunning(job.jobId());

        RestoreJob updated = registry.require(job.jobId());
        assertThat(updated.status()).isEqualTo(JobStatus.RUNNING);
        assertThat(updated.startedAt()).isEqualTo(T0.plusSeconds(5));
        assertThat(updated.finishedAt()).isNull();
    }

    @Test
    void updateProgressAdvancesBytesSent() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 1000L);
        registry.markRunning(job.jobId());

        registry.updateProgress(job.jobId(), 250L);

        assertThat(registry.require(job.jobId()).bytesSent()).isEqualTo(250L);
    }

    @Test
    void markSucceededStampsFinishTime() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 1000L);
        registry.markRunning(job.jobId());
        clock.advance(Duration.ofSeconds(30));

        registry.markSucceeded(job.jobId());

        RestoreJob updated = registry.require(job.jobId());
        assertThat(updated.status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(updated.finishedAt()).isEqualTo(T0.plusSeconds(30));
        assertThat(updated.error()).isNull();
    }

    @Test
    void markFailedRecordsTheErrorMessage() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 1000L);
        registry.markRunning(job.jobId());

        registry.markFailed(job.jobId(), "ERROR 1064 at line 12");

        RestoreJob updated = registry.require(job.jobId());
        assertThat(updated.status()).isEqualTo(JobStatus.FAILED);
        assertThat(updated.error()).isEqualTo("ERROR 1064 at line 12");
        assertThat(updated.finishedAt()).isEqualTo(T0);
    }

    @Test
    void progressPercentIsRoundedToOneDecimal() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 300_000_000L);
        registry.updateProgress(job.jobId(), 50_000_000L);

        assertThat(registry.require(job.jobId()).progressPercent()).isEqualTo(16.7);
    }

    @Test
    void progressPercentIsZeroWhenTotalIsUnknown() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 0L);

        assertThat(job.progressPercent()).isZero();
    }

    @Test
    void findLatestForReturnsTheMostRecentJobForThatDatabase() {
        registry.create(DbType.MARIADB, "orders", 100L);
        clock.advance(Duration.ofMinutes(1));
        RestoreJob second = registry.create(DbType.MARIADB, "orders", 200L);

        assertThat(registry.findLatestFor(DbType.MARIADB, "orders"))
                .map(RestoreJob::jobId)
                .contains(second.jobId());
    }

    @Test
    void findLatestForDistinguishesDbType() {
        RestoreJob mariadb = registry.create(DbType.MARIADB, "orders", 100L);
        registry.create(DbType.MONGODB, "orders", 200L);

        assertThat(registry.findLatestFor(DbType.MARIADB, "orders"))
                .map(RestoreJob::jobId)
                .contains(mariadb.jobId());
    }

    @Test
    void hasRunningJobForIsTrueOnlyWhileRunning() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 100L);
        assertThat(registry.hasRunningJobFor(DbType.MARIADB, "orders")).isTrue();

        registry.markRunning(job.jobId());
        assertThat(registry.hasRunningJobFor(DbType.MARIADB, "orders")).isTrue();

        registry.markSucceeded(job.jobId());
        assertThat(registry.hasRunningJobFor(DbType.MARIADB, "orders")).isFalse();
    }

    @Test
    void removeDeletesTheJobAndItsIndexEntry() {
        RestoreJob job = registry.create(DbType.MARIADB, "orders", 100L);

        registry.remove(job.jobId());

        assertThat(registry.find(job.jobId())).isEmpty();
        assertThat(registry.findLatestFor(DbType.MARIADB, "orders")).isEmpty();
    }

    @Test
    void purgeRemovesOnlyFinishedJobsOlderThanTheCutoff() {
        RestoreJob old = registry.create(DbType.MARIADB, "old", 100L);
        registry.markRunning(old.jobId());
        registry.markSucceeded(old.jobId());

        clock.advance(Duration.ofHours(25));

        RestoreJob recent = registry.create(DbType.MARIADB, "recent", 100L);
        registry.markRunning(recent.jobId());
        registry.markSucceeded(recent.jobId());

        RestoreJob running = registry.create(DbType.MARIADB, "running", 100L);
        registry.markRunning(running.jobId());

        int purged = registry.purgeFinishedBefore(clock.instant().minus(Duration.ofHours(24)));

        assertThat(purged).isEqualTo(1);
        assertThat(registry.find(old.jobId())).isEmpty();
        assertThat(registry.find(recent.jobId())).isPresent();
        assertThat(registry.find(running.jobId())).isPresent();
    }

    /** A clock whose instant can be moved forward, so retention logic needs no sleeping. */
    private static final class MutableClock extends Clock {
        private Instant now;

        MutableClock(Instant start) {
            this.now = start;
        }

        void advance(Duration amount) {
            now = now.plus(amount);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public java.time.ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=JobRegistryTest`
Expected: FAIL — compilation error, `JobRegistry`, `RestoreJob`, and `JobStatus` do not exist.

- [ ] **Step 3: Write JobStatus and JobNotFoundException**

Create `src/main/java/com/example/dbmgr/job/JobStatus.java`:

```java
package com.example.dbmgr.job;

public enum JobStatus {

    PENDING,
    RUNNING,
    SUCCEEDED,
    FAILED;

    public boolean isFinished() {
        return this == SUCCEEDED || this == FAILED;
    }
}
```

Create `src/main/java/com/example/dbmgr/core/exception/JobNotFoundException.java`:

```java
package com.example.dbmgr.core.exception;

public class JobNotFoundException extends RuntimeException {

    public JobNotFoundException(String jobId) {
        super("No restore job found with id '" + jobId + "'.");
    }
}
```

- [ ] **Step 4: Write RestoreJob**

Create `src/main/java/com/example/dbmgr/job/RestoreJob.java`:

```java
package com.example.dbmgr.job;

import com.example.dbmgr.provider.DbType;

import java.time.Instant;

public record RestoreJob(
        String jobId,
        DbType dbType,
        String databaseName,
        JobStatus status,
        long totalBytes,
        long bytesSent,
        Instant createdAt,
        Instant startedAt,
        Instant finishedAt,
        String error
) {

    /**
     * Share of the backup file already handed to the restore binary. This is not the share
     * of data applied — the value reaches 100% while the child process is still finishing.
     * Completion must always be judged from {@link #status()}.
     */
    public double progressPercent() {
        if (totalBytes <= 0) {
            return 0.0;
        }
        return Math.round(bytesSent * 1000.0 / totalBytes) / 10.0;
    }
}
```

- [ ] **Step 5: Write JobRegistry**

Create `src/main/java/com/example/dbmgr/job/JobRegistry.java`:

```java
package com.example.dbmgr.job;

import com.example.dbmgr.core.exception.JobNotFoundException;
import com.example.dbmgr.provider.DbType;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

/**
 * In-memory job store. State does not survive a pod restart, which is why the deployment is
 * pinned to a single replica — see spec section 12.2.
 */
@Component
public class JobRegistry {

    private final Map<String, RestoreJob> jobs = new ConcurrentHashMap<>();
    private final Map<DatabaseKey, String> latestByDatabase = new ConcurrentHashMap<>();
    private final Clock clock;

    public JobRegistry(Clock clock) {
        this.clock = clock;
    }

    private record DatabaseKey(DbType dbType, String databaseName) {
    }

    public RestoreJob create(DbType dbType, String databaseName, long totalBytes) {
        String jobId = UUID.randomUUID().toString();
        RestoreJob job = new RestoreJob(jobId, dbType, databaseName, JobStatus.PENDING,
                totalBytes, 0L, clock.instant(), null, null, null);
        jobs.put(jobId, job);
        latestByDatabase.put(new DatabaseKey(dbType, databaseName), jobId);
        return job;
    }

    public Optional<RestoreJob> find(String jobId) {
        return Optional.ofNullable(jobs.get(jobId));
    }

    public RestoreJob require(String jobId) {
        return find(jobId).orElseThrow(() -> new JobNotFoundException(jobId));
    }

    public Optional<RestoreJob> findLatestFor(DbType dbType, String databaseName) {
        String jobId = latestByDatabase.get(new DatabaseKey(dbType, databaseName));
        return jobId == null ? Optional.empty() : find(jobId);
    }

    public boolean hasRunningJobFor(DbType dbType, String databaseName) {
        return findLatestFor(dbType, databaseName)
                .map(job -> !job.status().isFinished())
                .orElse(false);
    }

    public void markRunning(String jobId) {
        update(jobId, job -> new RestoreJob(job.jobId(), job.dbType(), job.databaseName(),
                JobStatus.RUNNING, job.totalBytes(), job.bytesSent(),
                job.createdAt(), clock.instant(), null, null));
    }

    public void updateProgress(String jobId, long bytesSent) {
        update(jobId, job -> new RestoreJob(job.jobId(), job.dbType(), job.databaseName(),
                job.status(), job.totalBytes(), bytesSent,
                job.createdAt(), job.startedAt(), job.finishedAt(), job.error()));
    }

    public void markSucceeded(String jobId) {
        update(jobId, job -> new RestoreJob(job.jobId(), job.dbType(), job.databaseName(),
                JobStatus.SUCCEEDED, job.totalBytes(), job.bytesSent(),
                job.createdAt(), job.startedAt(), clock.instant(), null));
    }

    public void markFailed(String jobId, String error) {
        update(jobId, job -> new RestoreJob(job.jobId(), job.dbType(), job.databaseName(),
                JobStatus.FAILED, job.totalBytes(), job.bytesSent(),
                job.createdAt(), job.startedAt(), clock.instant(), error));
    }

    public void remove(String jobId) {
        RestoreJob removed = jobs.remove(jobId);
        if (removed != null) {
            latestByDatabase.remove(new DatabaseKey(removed.dbType(), removed.databaseName()), jobId);
        }
    }

    /** Drops finished jobs that reached their terminal state before {@code cutoff}. */
    public int purgeFinishedBefore(Instant cutoff) {
        int purged = 0;
        for (RestoreJob job : jobs.values()) {
            if (job.status().isFinished()
                    && job.finishedAt() != null
                    && job.finishedAt().isBefore(cutoff)) {
                remove(job.jobId());
                purged++;
            }
        }
        return purged;
    }

    private void update(String jobId, UnaryOperator<RestoreJob> mutation) {
        RestoreJob updated = jobs.computeIfPresent(jobId, (id, job) -> mutation.apply(job));
        if (updated == null) {
            throw new JobNotFoundException(jobId);
        }
    }
}
```

- [ ] **Step 6: Provide the Clock bean**

Add to `src/main/java/com/example/dbmgr/config/ExecutorConfig.java` — create the file now with just the clock; the executor bean is added in Task 15:

```java
package com.example.dbmgr.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class ExecutorConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
```

- [ ] **Step 7: Run test to verify it passes**

Run: `mvn -q test -Dtest=JobRegistryTest`
Expected: PASS — all fifteen tests green.

- [ ] **Step 8: Write the cleanup task test**

Create `src/test/java/com/example/dbmgr/job/JobCleanupTaskTest.java`:

```java
package com.example.dbmgr.job;

import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.provider.DbType;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

class JobCleanupTaskTest {

    @Test
    void purgesJobsOlderThanTheConfiguredRetention() {
        Instant start = Instant.parse("2026-08-05T10:00:00Z");
        Clock fixedAtStart = Clock.fixed(start, ZoneOffset.UTC);
        JobRegistry registry = new JobRegistry(fixedAtStart);

        RestoreJob job = registry.create(DbType.MARIADB, "orders", 100L);
        registry.markRunning(job.jobId());
        registry.markSucceeded(job.jobId());

        Clock muchLater = Clock.fixed(start.plus(Duration.ofHours(25)), ZoneOffset.UTC);
        RestoreProperties properties = new RestoreProperties(
                Path.of("/tmp"), Duration.ofMinutes(30), 1, 10, Duration.ofHours(24));

        new JobCleanupTask(registry, properties, muchLater).purgeExpiredJobs();

        assertThat(registry.find(job.jobId())).isEmpty();
    }

    @Test
    void keepsJobsInsideTheRetentionWindow() {
        Instant start = Instant.parse("2026-08-05T10:00:00Z");
        Clock fixedAtStart = Clock.fixed(start, ZoneOffset.UTC);
        JobRegistry registry = new JobRegistry(fixedAtStart);

        RestoreJob job = registry.create(DbType.MARIADB, "orders", 100L);
        registry.markRunning(job.jobId());
        registry.markSucceeded(job.jobId());

        Clock slightlyLater = Clock.fixed(start.plus(Duration.ofHours(1)), ZoneOffset.UTC);
        RestoreProperties properties = new RestoreProperties(
                Path.of("/tmp"), Duration.ofMinutes(30), 1, 10, Duration.ofHours(24));

        new JobCleanupTask(registry, properties, slightlyLater).purgeExpiredJobs();

        assertThat(registry.find(job.jobId())).isPresent();
    }
}
```

- [ ] **Step 9: Run test to verify it fails**

Run: `mvn -q test -Dtest=JobCleanupTaskTest`
Expected: FAIL — compilation error, `JobCleanupTask` does not exist.

- [ ] **Step 10: Write JobCleanupTask**

Create `src/main/java/com/example/dbmgr/job/JobCleanupTask.java`:

```java
package com.example.dbmgr.job;

import com.example.dbmgr.config.RestoreProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Clock;

@Component
public class JobCleanupTask {

    private static final Logger log = LoggerFactory.getLogger(JobCleanupTask.class);

    private final JobRegistry registry;
    private final RestoreProperties properties;
    private final Clock clock;

    public JobCleanupTask(JobRegistry registry, RestoreProperties properties, Clock clock) {
        this.registry = registry;
        this.properties = properties;
        this.clock = clock;
    }

    @Scheduled(fixedDelayString = "PT10M")
    public void purgeExpiredJobs() {
        int purged = registry.purgeFinishedBefore(clock.instant().minus(properties.jobRetention()));
        if (purged > 0) {
            log.info("Purged {} finished restore job(s) older than {}", purged, properties.jobRetention());
        }
    }
}
```

- [ ] **Step 11: Run tests to verify they pass**

Run: `mvn -q test -Dtest='JobRegistryTest,JobCleanupTaskTest'`
Expected: PASS.

- [ ] **Step 12: Commit**

```bash
git add src/main/java/com/example/dbmgr/job src/main/java/com/example/dbmgr/config/ExecutorConfig.java src/main/java/com/example/dbmgr/core/exception src/test/java/com/example/dbmgr/job
git commit -m "feat: add in-memory restore job registry with retention cleanup"
```

---

## Task 9: Upload store

**Files:**
- Create: `src/main/java/com/example/dbmgr/upload/UploadStore.java`
- Test: `src/test/java/com/example/dbmgr/upload/UploadStoreTest.java`

**Interfaces:**
- Consumes: `RestoreProperties` (Task 2)
- Produces: `UploadStore` bean with `Path store(MultipartFile file, String uploadId) throws IOException` and `void delete(Path file)`. `uploadId` must match `^[A-Za-z0-9-]{1,64}$`.

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/upload/UploadStoreTest.java`:

```java
package com.example.dbmgr.upload;

import com.example.dbmgr.config.RestoreProperties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.web.MockMultipartFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class UploadStoreTest {

    @TempDir
    Path tempDir;

    private UploadStore store;

    @BeforeEach
    void setUp() throws IOException {
        Path workDir = tempDir.resolve("uploads");
        store = new UploadStore(new RestoreProperties(
                workDir, Duration.ofMinutes(30), 1, 10, Duration.ofHours(24)));
    }

    @Test
    void createsWorkDirectoryOnConstruction() {
        assertThat(tempDir.resolve("uploads")).isDirectory();
    }

    @Test
    void storesFileContentUnderTheUploadId() throws IOException {
        MockMultipartFile file = new MockMultipartFile(
                "backup", "dump.sql.gz", "application/octet-stream",
                "payload".getBytes(StandardCharsets.UTF_8));

        Path stored = store.store(file, "abc-123");

        assertThat(stored).hasFileName("abc-123.dump");
        assertThat(Files.readString(stored)).isEqualTo("payload");
    }

    @Test
    void deleteRemovesTheStoredFile() throws IOException {
        MockMultipartFile file = new MockMultipartFile(
                "backup", "dump.sql.gz", "application/octet-stream",
                "payload".getBytes(StandardCharsets.UTF_8));
        Path stored = store.store(file, "abc-123");

        store.delete(stored);

        assertThat(stored).doesNotExist();
    }

    @Test
    void deleteIsQuietWhenTheFileIsAlreadyGone() {
        store.delete(tempDir.resolve("uploads").resolve("never-existed.dump"));
    }

    @Test
    void deleteToleratesNull() {
        store.delete(null);
    }

    /**
     * Upload ids are server-generated, but rejecting path separators keeps the guarantee
     * local to this class rather than depending on every caller getting it right.
     */
    @Test
    void rejectsUploadIdContainingPathTraversal() {
        MockMultipartFile file = new MockMultipartFile(
                "backup", "dump.sql.gz", "application/octet-stream", new byte[0]);

        assertThatThrownBy(() -> store.store(file, "../../etc/passwd"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsEmptyUploadId() {
        MockMultipartFile file = new MockMultipartFile(
                "backup", "dump.sql.gz", "application/octet-stream", new byte[0]);

        assertThatThrownBy(() -> store.store(file, ""))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=UploadStoreTest`
Expected: FAIL — compilation error, `UploadStore` does not exist.

- [ ] **Step 3: Write the implementation**

Create `src/main/java/com/example/dbmgr/upload/UploadStore.java`:

```java
package com.example.dbmgr.upload;

import com.example.dbmgr.config.RestoreProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.regex.Pattern;

/**
 * Moves an uploaded multipart file into the restore work directory. Tomcat has already
 * streamed the body to disk (file-size-threshold is 0B) and spring.servlet.multipart.location
 * points at the same filesystem, so transferTo is a rename rather than a copy.
 */
@Component
public class UploadStore {

    private static final Logger log = LoggerFactory.getLogger(UploadStore.class);
    private static final Pattern UPLOAD_ID = Pattern.compile("^[A-Za-z0-9-]{1,64}$");

    private final Path workDir;

    public UploadStore(RestoreProperties properties) throws IOException {
        this.workDir = properties.workDir();
        Files.createDirectories(this.workDir);
    }

    public Path store(MultipartFile file, String uploadId) throws IOException {
        if (uploadId == null || !UPLOAD_ID.matcher(uploadId).matches()) {
            throw new IllegalArgumentException("Illegal upload id '" + uploadId + "'");
        }
        Path target = workDir.resolve(uploadId + ".dump");
        file.transferTo(target);
        return target;
    }

    public void delete(Path file) {
        if (file == null) {
            return;
        }
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            log.warn("Could not delete temporary backup {}: {}", file, e.getMessage());
        }
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn -q test -Dtest=UploadStoreTest`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/dbmgr/upload src/test/java/com/example/dbmgr/upload
git commit -m "feat: add upload store for streaming backups into the work directory"
```

---

## Task 10: Provider abstraction and registry

**Files:**
- Create: `src/main/java/com/example/dbmgr/provider/DatabaseStats.java`
- Create: `src/main/java/com/example/dbmgr/provider/DatabaseAdmin.java`
- Create: `src/main/java/com/example/dbmgr/provider/RestoreEngine.java`
- Create: `src/main/java/com/example/dbmgr/provider/ProviderRegistry.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/RestoreFailedException.java`
- Test: `src/test/java/com/example/dbmgr/provider/ProviderRegistryTest.java`

**Interfaces:**
- Consumes: `DbType` (Task 4)
- Produces:
  - `record DatabaseStats(long sizeBytes, long objectCount)`
  - `interface DatabaseAdmin` — `DbType dbType()`, `boolean exists(String)`, `void create(String)`, `void drop(String)`, `void createUser(String databaseName, String username, String password)`, `void dropUser(String databaseName, String username)`, `DatabaseStats inspect(String)`, `List<String> listDatabases()`
  - `interface RestoreEngine` — `DbType dbType()`, `void restore(String databaseName, Path backupFile, LongConsumer progressListener)` throwing `RestoreFailedException`
  - `ProviderRegistry` bean with `DatabaseAdmin adminFor(DbType)` and `RestoreEngine engineFor(DbType)`
  - `RestoreFailedException(String message)`

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/provider/ProviderRegistryTest.java`:

```java
package com.example.dbmgr.provider;

import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;
import java.util.function.LongConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProviderRegistryTest {

    private final DatabaseAdmin mariaAdmin = new StubAdmin(DbType.MARIADB);
    private final DatabaseAdmin mongoAdmin = new StubAdmin(DbType.MONGODB);
    private final RestoreEngine mariaEngine = new StubEngine(DbType.MARIADB);

    @Test
    void resolvesAdminByType() {
        ProviderRegistry registry = new ProviderRegistry(
                List.of(mariaAdmin, mongoAdmin), List.of(mariaEngine));

        assertThat(registry.adminFor(DbType.MARIADB)).isSameAs(mariaAdmin);
        assertThat(registry.adminFor(DbType.MONGODB)).isSameAs(mongoAdmin);
    }

    @Test
    void resolvesEngineByType() {
        ProviderRegistry registry = new ProviderRegistry(
                List.of(mariaAdmin, mongoAdmin), List.of(mariaEngine));

        assertThat(registry.engineFor(DbType.MARIADB)).isSameAs(mariaEngine);
    }

    @Test
    void failsFastWhenAnAdminIsMissing() {
        ProviderRegistry registry = new ProviderRegistry(List.of(mariaAdmin), List.of(mariaEngine));

        assertThatThrownBy(() -> registry.adminFor(DbType.MONGODB))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("MONGODB");
    }

    @Test
    void failsFastWhenAnEngineIsMissing() {
        ProviderRegistry registry = new ProviderRegistry(
                List.of(mariaAdmin, mongoAdmin), List.of(mariaEngine));

        assertThatThrownBy(() -> registry.engineFor(DbType.MONGODB))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("MONGODB");
    }

    private record StubAdmin(DbType type) implements DatabaseAdmin {
        @Override public DbType dbType() { return type; }
        @Override public boolean exists(String databaseName) { return false; }
        @Override public void create(String databaseName) { }
        @Override public void drop(String databaseName) { }
        @Override public void createUser(String databaseName, String username, String password) { }
        @Override public void dropUser(String databaseName, String username) { }
        @Override public DatabaseStats inspect(String databaseName) { return new DatabaseStats(0, 0); }
        @Override public List<String> listDatabases() { return List.of(); }
    }

    private record StubEngine(DbType type) implements RestoreEngine {
        @Override public DbType dbType() { return type; }
        @Override public void restore(String databaseName, Path backupFile, LongConsumer progress) { }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=ProviderRegistryTest`
Expected: FAIL — compilation error, none of the provider types exist.

- [ ] **Step 3: Write the value type and exception**

Create `src/main/java/com/example/dbmgr/provider/DatabaseStats.java`:

```java
package com.example.dbmgr.provider;

/**
 * @param sizeBytes   on-disk size; data + index length for MariaDB, dataSize for MongoDB
 * @param objectCount table count for MariaDB, collection count for MongoDB
 */
public record DatabaseStats(long sizeBytes, long objectCount) {
}
```

Create `src/main/java/com/example/dbmgr/core/exception/RestoreFailedException.java`:

```java
package com.example.dbmgr.core.exception;

/**
 * Thrown by a RestoreEngine when the external restore process fails, times out, or produces
 * an unusable result. The message is surfaced verbatim in the job's error field, so it must
 * never contain a password.
 */
public class RestoreFailedException extends RuntimeException {

    public RestoreFailedException(String message) {
        super(message);
    }

    public RestoreFailedException(String message, Throwable cause) {
        super(message, cause);
    }
}
```

- [ ] **Step 4: Write the two interfaces**

Create `src/main/java/com/example/dbmgr/provider/DatabaseAdmin.java`:

```java
package com.example.dbmgr.provider;

import java.util.List;

/** Database-level administration for one database engine. */
public interface DatabaseAdmin {

    DbType dbType();

    boolean exists(String databaseName);

    /** Creates the database. MongoDB has no such DDL, so its implementation is a no-op. */
    void create(String databaseName);

    /** Drops the database if present; succeeds quietly when it is absent. */
    void drop(String databaseName);

    /** Creates a user scoped to {@code databaseName} with full rights on that database only. */
    void createUser(String databaseName, String username, String password);

    /** Drops the user if present; succeeds quietly when it is absent. */
    void dropUser(String databaseName, String username);

    DatabaseStats inspect(String databaseName);

    /** All non-system databases, sorted by name. */
    List<String> listDatabases();
}
```

Create `src/main/java/com/example/dbmgr/provider/RestoreEngine.java`:

```java
package com.example.dbmgr.provider;

import com.example.dbmgr.core.exception.RestoreFailedException;

import java.nio.file.Path;
import java.util.function.LongConsumer;

/** Streams a gzipped backup file into a database using the engine's official CLI tool. */
public interface RestoreEngine {

    DbType dbType();

    /**
     * @param progressListener receives the number of bytes read from the backup file so far;
     *                         called periodically while the restore runs
     * @throws RestoreFailedException when the process fails or exceeds the configured timeout
     */
    void restore(String databaseName, Path backupFile, LongConsumer progressListener);
}
```

- [ ] **Step 5: Write ProviderRegistry**

Create `src/main/java/com/example/dbmgr/provider/ProviderRegistry.java`:

```java
package com.example.dbmgr.provider;

import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

@Component
public class ProviderRegistry {

    private final Map<DbType, DatabaseAdmin> admins;
    private final Map<DbType, RestoreEngine> engines;

    public ProviderRegistry(List<DatabaseAdmin> admins, List<RestoreEngine> engines) {
        this.admins = admins.stream()
                .collect(Collectors.toMap(DatabaseAdmin::dbType, Function.identity()));
        this.engines = engines.stream()
                .collect(Collectors.toMap(RestoreEngine::dbType, Function.identity()));
    }

    public DatabaseAdmin adminFor(DbType dbType) {
        DatabaseAdmin admin = admins.get(dbType);
        if (admin == null) {
            throw new IllegalStateException("No DatabaseAdmin registered for " + dbType);
        }
        return admin;
    }

    public RestoreEngine engineFor(DbType dbType) {
        RestoreEngine engine = engines.get(dbType);
        if (engine == null) {
            throw new IllegalStateException("No RestoreEngine registered for " + dbType);
        }
        return engine;
    }
}
```

- [ ] **Step 6: Run test to verify it passes**

Run: `mvn -q test -Dtest=ProviderRegistryTest`
Expected: PASS.

- [ ] **Step 7: Commit**

```bash
git add src/main/java/com/example/dbmgr/provider src/main/java/com/example/dbmgr/core/exception src/test/java/com/example/dbmgr/provider
git commit -m "feat: add DatabaseAdmin and RestoreEngine abstractions with a provider registry"
```

---

## Task 11: MariaDB administration

**Files:**
- Create: `src/main/java/com/example/dbmgr/config/DataSourceConfig.java`
- Create: `src/main/java/com/example/dbmgr/provider/mariadb/MariaDbAdmin.java`
- Test: `src/test/java/com/example/dbmgr/provider/mariadb/MariaDbAdminIntegrationTest.java`

**Interfaces:**
- Consumes: `DatabaseAdmin`, `DatabaseStats`, `DbType` (Task 10/4), `MariaDbProperties` (Task 2), `DatabaseNameValidator` (Task 4)
- Produces: `MariaDbAdmin implements DatabaseAdmin` (Spring bean); beans `DataSource mariaDbDataSource` and `JdbcTemplate mariaDbJdbcTemplate`

**Requires Docker** — this test starts a real MariaDB container.

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/provider/mariadb/MariaDbAdminIntegrationTest.java`:

```java
package com.example.dbmgr.provider.mariadb;

import com.example.dbmgr.core.exception.InvalidDatabaseNameException;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.Statement;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class MariaDbAdminIntegrationTest {

    private static final String ROOT_PASSWORD = "root-secret";

    @Container
    static MariaDBContainer<?> mariadb = new MariaDBContainer<>("mariadb:11.4")
            .withEnv("MARIADB_ROOT_PASSWORD", ROOT_PASSWORD);

    static DataSource dataSource;
    static MariaDbAdmin admin;

    @BeforeAll
    static void setUp() {
        HikariDataSource hikari = new HikariDataSource();
        // Server-level URL with no default schema, matching production DataSourceConfig.
        hikari.setJdbcUrl("jdbc:mariadb://" + mariadb.getHost() + ":" + mariadb.getMappedPort(3306) + "/");
        hikari.setUsername("root");
        hikari.setPassword(ROOT_PASSWORD);
        dataSource = hikari;
        admin = new MariaDbAdmin(new JdbcTemplate(hikari));
    }

    private String uniqueName() {
        return "db_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    @Test
    void reportsItsDbType() {
        assertThat(admin.dbType()).isEqualTo(DbType.MARIADB);
    }

    @Test
    void createsAndDetectsDatabase() {
        String name = uniqueName();
        assertThat(admin.exists(name)).isFalse();

        admin.create(name);

        assertThat(admin.exists(name)).isTrue();
        admin.drop(name);
        assertThat(admin.exists(name)).isFalse();
    }

    @Test
    void dropIsQuietWhenDatabaseIsAbsent() {
        admin.drop(uniqueName());
    }

    @Test
    void inspectReportsZeroForAnEmptyDatabase() {
        String name = uniqueName();
        admin.create(name);

        DatabaseStats stats = admin.inspect(name);

        assertThat(stats.objectCount()).isZero();
        assertThat(stats.sizeBytes()).isZero();
        admin.drop(name);
    }

    @Test
    void inspectCountsTables() throws Exception {
        String name = uniqueName();
        admin.create(name);
        execute("CREATE TABLE `" + name + "`.`orders` (id INT PRIMARY KEY)");
        execute("CREATE TABLE `" + name + "`.`items` (id INT PRIMARY KEY)");

        assertThat(admin.inspect(name).objectCount()).isEqualTo(2);
        admin.drop(name);
    }

    @Test
    void listDatabasesExcludesSystemSchemas() {
        String name = uniqueName();
        admin.create(name);

        assertThat(admin.listDatabases())
                .contains(name)
                .doesNotContain("mysql", "information_schema", "performance_schema", "sys");
        admin.drop(name);
    }

    @Test
    void createsUserThatCanReachOnlyItsOwnDatabase() throws Exception {
        String owned = uniqueName();
        String other = uniqueName();
        admin.create(owned);
        admin.create(other);

        String password = "Abc123Abc123Abc123Abc123Abc12345";
        admin.createUser(owned, owned, password);

        try (HikariDataSource asUser = new HikariDataSource()) {
            asUser.setJdbcUrl("jdbc:mariadb://" + mariadb.getHost()
                    + ":" + mariadb.getMappedPort(3306) + "/" + owned);
            asUser.setUsername(owned);
            asUser.setPassword(password);
            JdbcTemplate userJdbc = new JdbcTemplate(asUser);

            userJdbc.execute("CREATE TABLE `mine` (id INT PRIMARY KEY)");

            assertThatThrownBy(() ->
                    userJdbc.execute("CREATE TABLE `" + other + "`.`nope` (id INT PRIMARY KEY)"))
                    .hasMessageContaining("denied");
        }

        admin.dropUser(owned, owned);
        admin.drop(owned);
        admin.drop(other);
    }

    @Test
    void dropUserIsQuietWhenUserIsAbsent() {
        admin.dropUser("irrelevant", uniqueName());
    }

    @Test
    void rejectsInvalidDatabaseNameBeforeTouchingTheServer() {
        assertThatThrownBy(() -> admin.create("my-db"))
                .isInstanceOf(InvalidDatabaseNameException.class);
        assertThatThrownBy(() -> admin.exists("my;db"))
                .isInstanceOf(InvalidDatabaseNameException.class);
    }

    @Test
    void rejectsPasswordOutsideTheGeneratedCharset() {
        String name = uniqueName();
        assertThatThrownBy(() -> admin.createUser(name, name, "has'quote"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static void execute(String sql) throws Exception {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=MariaDbAdminIntegrationTest`
Expected: FAIL — compilation error, `MariaDbAdmin` does not exist.

- [ ] **Step 3: Write the DataSource configuration**

Create `src/main/java/com/example/dbmgr/config/DataSourceConfig.java`:

```java
package com.example.dbmgr.config;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;

/**
 * The JDBC URL deliberately carries no schema — this service administers the MariaDB server
 * as a whole and names the target database explicitly in every statement.
 */
@Configuration
public class DataSourceConfig {

    @Bean
    DataSource mariaDbDataSource(MariaDbProperties properties) {
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setJdbcUrl("jdbc:mariadb://" + properties.host() + ":" + properties.port() + "/");
        dataSource.setUsername(properties.adminUsername());
        dataSource.setPassword(properties.adminPassword());
        dataSource.setMaximumPoolSize(4);
        dataSource.setPoolName("mariadb-admin");
        return dataSource;
    }

    @Bean
    JdbcTemplate mariaDbJdbcTemplate(DataSource mariaDbDataSource) {
        return new JdbcTemplate(mariaDbDataSource);
    }
}
```

- [ ] **Step 4: Write MariaDbAdmin**

Create `src/main/java/com/example/dbmgr/provider/mariadb/MariaDbAdmin.java`:

```java
package com.example.dbmgr.provider.mariadb;

import com.example.dbmgr.core.DatabaseNameValidator;
import com.example.dbmgr.provider.DatabaseAdmin;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

@Component
public class MariaDbAdmin implements DatabaseAdmin {

    private static final Set<String> SYSTEM_DATABASES =
            Set.of("mysql", "information_schema", "performance_schema", "sys");

    /**
     * CREATE USER cannot bind parameters, so the password is inlined. Restricting it to the
     * generated alphanumeric charset makes the inlined literal provably safe — no escaping
     * is possible or required. Anything else is a programming error and fails loudly.
     */
    private static final Pattern SAFE_PASSWORD = Pattern.compile("^[A-Za-z0-9]{1,128}$");

    private final JdbcTemplate jdbc;

    public MariaDbAdmin(JdbcTemplate mariaDbJdbcTemplate) {
        this.jdbc = mariaDbJdbcTemplate;
    }

    @Override
    public DbType dbType() {
        return DbType.MARIADB;
    }

    @Override
    public boolean exists(String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME = ?",
                Integer.class, databaseName);
        return count != null && count > 0;
    }

    @Override
    public void create(String databaseName) {
        jdbc.execute("CREATE DATABASE " + quoteIdentifier(databaseName));
    }

    @Override
    public void drop(String databaseName) {
        jdbc.execute("DROP DATABASE IF EXISTS " + quoteIdentifier(databaseName));
    }

    @Override
    public void createUser(String databaseName, String username, String password) {
        DatabaseNameValidator.requireValid(username);
        requireSafePassword(password);
        jdbc.execute("CREATE USER '" + username + "'@'%' IDENTIFIED BY '" + password + "'");
        jdbc.execute("GRANT ALL PRIVILEGES ON " + quoteIdentifier(databaseName)
                + ".* TO '" + username + "'@'%'");
        jdbc.execute("FLUSH PRIVILEGES");
    }

    @Override
    public void dropUser(String databaseName, String username) {
        DatabaseNameValidator.requireValid(username);
        jdbc.execute("DROP USER IF EXISTS '" + username + "'@'%'");
        jdbc.execute("FLUSH PRIVILEGES");
    }

    @Override
    public DatabaseStats inspect(String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
        return jdbc.queryForObject("""
                        SELECT COALESCE(SUM(DATA_LENGTH + INDEX_LENGTH), 0) AS size_bytes,
                               COUNT(*) AS object_count
                        FROM information_schema.TABLES
                        WHERE TABLE_SCHEMA = ?
                        """,
                (rs, rowNum) -> new DatabaseStats(rs.getLong("size_bytes"), rs.getLong("object_count")),
                databaseName);
    }

    @Override
    public List<String> listDatabases() {
        return jdbc.queryForList(
                        "SELECT SCHEMA_NAME FROM information_schema.SCHEMATA", String.class)
                .stream()
                .filter(name -> !SYSTEM_DATABASES.contains(name))
                .sorted()
                .toList();
    }

    private static String quoteIdentifier(String name) {
        DatabaseNameValidator.requireValid(name);
        return "`" + name + "`";
    }

    private static void requireSafePassword(String password) {
        if (password == null || !SAFE_PASSWORD.matcher(password).matches()) {
            throw new IllegalArgumentException(
                    "Password must be 1-128 alphanumeric characters; see CredentialGenerator.");
        }
    }
}
```

- [ ] **Step 5: Run test to verify it passes**

Run: `mvn -q test -Dtest=MariaDbAdminIntegrationTest`
Expected: PASS — all ten tests green (requires a running Docker daemon).

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/example/dbmgr/config/DataSourceConfig.java src/main/java/com/example/dbmgr/provider/mariadb src/test/java/com/example/dbmgr/provider/mariadb
git commit -m "feat: add MariaDB database and user administration"
```

---

## Task 12: MongoDB administration

**Files:**
- Create: `src/main/java/com/example/dbmgr/config/MongoClientConfig.java`
- Create: `src/main/java/com/example/dbmgr/provider/mongodb/MongoDbAdmin.java`
- Test: `src/test/java/com/example/dbmgr/provider/mongodb/MongoDbAdminIntegrationTest.java`

**Interfaces:**
- Consumes: `DatabaseAdmin`, `DatabaseStats`, `DbType` (Task 10/4), `MongoDbProperties` (Task 2), `DatabaseNameValidator` (Task 4)
- Produces: `MongoDbAdmin implements DatabaseAdmin` (Spring bean); bean `MongoClient mongoClient`

**Requires Docker.**

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/provider/mongodb/MongoDbAdminIntegrationTest.java`:

```java
package com.example.dbmgr.provider.mongodb;

import com.example.dbmgr.core.exception.InvalidDatabaseNameException;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class MongoDbAdminIntegrationTest {

    @Container
    static MongoDBContainer mongo = new MongoDBContainer("mongo:8.0");

    static MongoClient client;
    static MongoDbAdmin admin;

    @BeforeAll
    static void setUp() {
        client = MongoClients.create(mongo.getConnectionString());
        admin = new MongoDbAdmin(client);
    }

    @AfterAll
    static void tearDown() {
        client.close();
    }

    private String uniqueName() {
        return "db_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    private void insertOneDocument(String databaseName, String collection) {
        client.getDatabase(databaseName).getCollection(collection)
                .insertOne(new Document("value", 1));
    }

    @Test
    void reportsItsDbType() {
        assertThat(admin.dbType()).isEqualTo(DbType.MONGODB);
    }

    /** MongoDB has no CREATE DATABASE; create() must not fail and must not materialise it. */
    @Test
    void createIsANoOp() {
        String name = uniqueName();

        admin.create(name);

        assertThat(admin.listDatabases()).doesNotContain(name);
    }

    @Test
    void existsBecomesTrueOnceDataIsWritten() {
        String name = uniqueName();
        assertThat(admin.exists(name)).isFalse();

        insertOneDocument(name, "orders");

        assertThat(admin.exists(name)).isTrue();
        admin.drop(name);
    }

    /**
     * Spec section 12.3: an empty MongoDB database is invisible to listDatabases, so a
     * database that only has a provisioned user must still report exists == true.
     */
    @Test
    void existsIsTrueForAnEmptyDatabaseThatHasAUser() {
        String name = uniqueName();
        admin.createUser(name, name, "Abc123Abc123Abc123Abc123Abc12345");

        assertThat(admin.exists(name)).isTrue();
        assertThat(admin.inspect(name).objectCount()).isZero();

        admin.dropUser(name, name);
        assertThat(admin.exists(name)).isFalse();
    }

    @Test
    void dropRemovesTheDatabase() {
        String name = uniqueName();
        insertOneDocument(name, "orders");

        admin.drop(name);

        assertThat(admin.exists(name)).isFalse();
    }

    @Test
    void dropIsQuietWhenDatabaseIsAbsent() {
        admin.drop(uniqueName());
    }

    @Test
    void inspectCountsCollections() {
        String name = uniqueName();
        insertOneDocument(name, "orders");
        insertOneDocument(name, "items");

        DatabaseStats stats = admin.inspect(name);

        assertThat(stats.objectCount()).isEqualTo(2);
        assertThat(stats.sizeBytes()).isPositive();
        admin.drop(name);
    }

    @Test
    void listDatabasesExcludesSystemDatabases() {
        String name = uniqueName();
        insertOneDocument(name, "orders");

        assertThat(admin.listDatabases())
                .contains(name)
                .doesNotContain("admin", "local", "config");
        admin.drop(name);
    }

    @Test
    void dropUserIsQuietWhenUserIsAbsent() {
        admin.dropUser(uniqueName(), "nobody");
    }

    @Test
    void rejectsInvalidDatabaseName() {
        assertThatThrownBy(() -> admin.exists("my-db"))
                .isInstanceOf(InvalidDatabaseNameException.class);
        assertThatThrownBy(() -> admin.drop("my.db"))
                .isInstanceOf(InvalidDatabaseNameException.class);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=MongoDbAdminIntegrationTest`
Expected: FAIL — compilation error, `MongoDbAdmin` does not exist.

- [ ] **Step 3: Write the MongoClient configuration**

Create `src/main/java/com/example/dbmgr/config/MongoClientConfig.java`:

```java
package com.example.dbmgr.config;

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCredential;
import com.mongodb.ServerAddress;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

/**
 * Credentials are supplied through MongoCredential rather than embedded in a connection
 * string, so an admin password containing URI-significant characters needs no
 * percent-encoding and never appears in a URI that might be logged.
 */
@Configuration
public class MongoClientConfig {

    @Bean(destroyMethod = "close")
    MongoClient mongoClient(MongoDbProperties properties) {
        MongoClientSettings.Builder builder = MongoClientSettings.builder()
                .applyToClusterSettings(cluster -> cluster.hosts(
                        List.of(new ServerAddress(properties.host(), properties.port()))));

        if (properties.adminUsername() != null && !properties.adminUsername().isBlank()) {
            builder.credential(MongoCredential.createCredential(
                    properties.adminUsername(),
                    properties.authDatabase(),
                    properties.adminPassword().toCharArray()));
        }

        return MongoClients.create(builder.build());
    }
}
```

- [ ] **Step 4: Write MongoDbAdmin**

Create `src/main/java/com/example/dbmgr/provider/mongodb/MongoDbAdmin.java`:

```java
package com.example.dbmgr.provider.mongodb;

import com.example.dbmgr.core.DatabaseNameValidator;
import com.example.dbmgr.provider.DatabaseAdmin;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;
import com.mongodb.MongoCommandException;
import com.mongodb.client.MongoClient;
import org.bson.Document;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@Component
public class MongoDbAdmin implements DatabaseAdmin {

    private static final Set<String> SYSTEM_DATABASES = Set.of("admin", "local", "config");
    private static final int USER_NOT_FOUND = 11;

    private final MongoClient client;

    public MongoDbAdmin(MongoClient mongoClient) {
        this.client = mongoClient;
    }

    @Override
    public DbType dbType() {
        return DbType.MONGODB;
    }

    /**
     * A MongoDB database only appears in listDatabases once it holds data, so an empty
     * database provisioned by this service would otherwise look absent. Treating "has a
     * user" as existence keeps the API honest without writing a placeholder collection.
     */
    @Override
    public boolean exists(String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
        for (String name : client.listDatabaseNames()) {
            if (name.equals(databaseName)) {
                return true;
            }
        }
        return hasAnyUser(databaseName);
    }

    /** MongoDB creates a database implicitly on first write; nothing to do here. */
    @Override
    public void create(String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
    }

    @Override
    public void drop(String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
        client.getDatabase(databaseName).drop();
    }

    @Override
    public void createUser(String databaseName, String username, String password) {
        DatabaseNameValidator.requireValid(databaseName);
        DatabaseNameValidator.requireValid(username);
        client.getDatabase(databaseName).runCommand(new Document("createUser", username)
                .append("pwd", password)
                .append("roles", List.of(
                        new Document("role", "dbOwner").append("db", databaseName))));
    }

    @Override
    public void dropUser(String databaseName, String username) {
        DatabaseNameValidator.requireValid(databaseName);
        DatabaseNameValidator.requireValid(username);
        try {
            client.getDatabase(databaseName).runCommand(new Document("dropUser", username));
        } catch (MongoCommandException e) {
            if (e.getErrorCode() != USER_NOT_FOUND) {
                throw e;
            }
        }
    }

    @Override
    public DatabaseStats inspect(String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
        Document stats = client.getDatabase(databaseName).runCommand(new Document("dbStats", 1));
        return new DatabaseStats(asLong(stats, "dataSize"), asLong(stats, "collections"));
    }

    @Override
    public List<String> listDatabases() {
        List<String> names = new ArrayList<>();
        for (String name : client.listDatabaseNames()) {
            if (!SYSTEM_DATABASES.contains(name)) {
                names.add(name);
            }
        }
        names.sort(String::compareTo);
        return List.copyOf(names);
    }

    private boolean hasAnyUser(String databaseName) {
        Document result = client.getDatabase(databaseName)
                .runCommand(new Document("usersInfo", 1));
        List<?> users = result.getList("users", Object.class);
        return users != null && !users.isEmpty();
    }

    /** dbStats returns numbers as Integer, Long, or Double depending on magnitude. */
    private static long asLong(Document document, String key) {
        Object value = document.get(key);
        return value instanceof Number number ? number.longValue() : 0L;
    }
}
```

- [ ] **Step 5: Run test to verify it passes**

Run: `mvn -q test -Dtest=MongoDbAdminIntegrationTest`
Expected: PASS — all ten tests green.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/example/dbmgr/config/MongoClientConfig.java src/main/java/com/example/dbmgr/provider/mongodb src/test/java/com/example/dbmgr/provider/mongodb
git commit -m "feat: add MongoDB database and user administration"
```

---

## Task 13: MariaDB restore engine

**Files:**
- Create: `src/main/java/com/example/dbmgr/provider/mariadb/MariaDbRestoreEngine.java`
- Test: `src/test/java/com/example/dbmgr/testsupport/CliAvailability.java`
- Test: `src/test/java/com/example/dbmgr/provider/mariadb/MariaDbRestoreEngineIntegrationTest.java`

**Interfaces:**
- Consumes: `RestoreEngine`, `DbType` (Task 10/4), `CommandRunner`, `CountingInputStream` (Tasks 7/5), `MariaDbProperties`, `RestoreProperties` (Task 2)
- Produces: `MariaDbRestoreEngine implements RestoreEngine` (Spring bean); test helper `CliAvailability.mariadbAvailable()`, `CliAvailability.mongorestoreAvailable()`, `CliAvailability.mongodumpAvailable()`

**Requires Docker and the `mariadb` client binary on PATH.**

- [ ] **Step 1: Write the CLI availability helper**

Create `src/test/java/com/example/dbmgr/testsupport/CliAvailability.java`:

```java
package com.example.dbmgr.testsupport;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

/**
 * Integration tests that drive a real CLI binary are skipped when that binary is absent, so
 * a developer without the MongoDB/MariaDB client tools installed is not blocked. CI runs on
 * the production base image, where all three binaries are present and nothing is skipped.
 */
public final class CliAvailability {

    private CliAvailability() {
    }

    public static boolean mariadbAvailable() {
        return isAvailable("mariadb");
    }

    public static boolean mongorestoreAvailable() {
        return isAvailable("mongorestore");
    }

    public static boolean mongodumpAvailable() {
        return isAvailable("mongodump");
    }

    private static boolean isAvailable(String binary) {
        try {
            Process process = new ProcessBuilder(binary, "--version")
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD)
                    .redirectError(ProcessBuilder.Redirect.DISCARD)
                    .start();
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                warn(binary);
                return false;
            }
            boolean available = process.exitValue() == 0;
            if (!available) {
                warn(binary);
            }
            return available;
        } catch (IOException e) {
            warn(binary);
            return false;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            warn(binary);
            return false;
        }
    }

    private static void warn(String binary) {
        System.err.println("[SKIPPED] '" + binary + "' is not on PATH. "
                + "Restore integration tests for it will not run. "
                + "Install it locally, or run the suite in the project's Docker image.");
    }
}
```

- [ ] **Step 2: Write the failing test**

Create `src/test/java/com/example/dbmgr/provider/mariadb/MariaDbRestoreEngineIntegrationTest.java`:

```java
package com.example.dbmgr.provider.mariadb;

import com.example.dbmgr.config.MariaDbProperties;
import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.core.exception.RestoreFailedException;
import com.example.dbmgr.process.CommandRunner;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.testsupport.BackupFixtures;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
@EnabledIf("com.example.dbmgr.testsupport.CliAvailability#mariadbAvailable")
class MariaDbRestoreEngineIntegrationTest {

    private static final String ROOT_PASSWORD = "root-secret";

    @Container
    static MariaDBContainer<?> mariadb = new MariaDBContainer<>("mariadb:11.4")
            .withEnv("MARIADB_ROOT_PASSWORD", ROOT_PASSWORD);

    @TempDir
    Path tempDir;

    static MariaDbAdmin admin;
    static MariaDbRestoreEngine engine;

    @BeforeAll
    static void setUp() {
        HikariDataSource hikari = new HikariDataSource();
        hikari.setJdbcUrl("jdbc:mariadb://" + mariadb.getHost() + ":" + mariadb.getMappedPort(3306) + "/");
        hikari.setUsername("root");
        hikari.setPassword(ROOT_PASSWORD);
        admin = new MariaDbAdmin(new JdbcTemplate(hikari));

        MariaDbProperties properties = new MariaDbProperties(
                mariadb.getHost(), mariadb.getMappedPort(3306), "root", ROOT_PASSWORD);
        RestoreProperties restoreProperties = new RestoreProperties(
                Path.of(System.getProperty("java.io.tmpdir")),
                Duration.ofMinutes(5), 1, 10, Duration.ofHours(24));

        engine = new MariaDbRestoreEngine(properties, restoreProperties, new CommandRunner());
    }

    private String uniqueName() {
        return "db_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    @Test
    void reportsItsDbType() {
        assertThat(engine.dbType()).isEqualTo(DbType.MARIADB);
    }

    @Test
    void restoresTablesAndRowsFromGzippedDump() throws Exception {
        String name = uniqueName();
        admin.create(name);
        Path backup = BackupFixtures.gzipOf(tempDir.resolve("dump.sql.gz"), """
                CREATE TABLE `orders` (`id` INT NOT NULL PRIMARY KEY, `label` VARCHAR(32));
                INSERT INTO `orders` VALUES (1, 'one'), (2, 'two'), (3, 'three');
                CREATE TABLE `items` (`id` INT NOT NULL PRIMARY KEY);
                """);

        engine.restore(name, backup, bytes -> { });

        assertThat(admin.inspect(name).objectCount()).isEqualTo(2);
        admin.drop(name);
    }

    @Test
    void reportsProgressUpToTheFullFileSize() throws Exception {
        String name = uniqueName();
        admin.create(name);
        StringBuilder sql = new StringBuilder("CREATE TABLE `bulk` (`id` INT NOT NULL PRIMARY KEY);\n");
        for (int i = 0; i < 5000; i++) {
            sql.append("INSERT INTO `bulk` VALUES (").append(i).append(");\n");
        }
        Path backup = BackupFixtures.gzipOf(tempDir.resolve("bulk.sql.gz"), sql.toString());
        long fileSize = java.nio.file.Files.size(backup);

        AtomicLong lastReported = new AtomicLong();
        engine.restore(name, backup, lastReported::set);

        assertThat(lastReported.get()).isEqualTo(fileSize);
        admin.drop(name);
    }

    @Test
    void failsWithStderrDetailWhenSqlIsInvalid() throws Exception {
        String name = uniqueName();
        admin.create(name);
        Path backup = BackupFixtures.gzipOf(tempDir.resolve("bad.sql.gz"),
                "CREATE TABLE `orders` (this is not valid sql);\n");

        assertThatThrownBy(() -> engine.restore(name, backup, bytes -> { }))
                .isInstanceOf(RestoreFailedException.class)
                .hasMessageContaining("mariadb exited with code");

        admin.drop(name);
    }

    /** A failed restore must leave the database in place for diagnosis (spec section 6.4). */
    @Test
    void leavesTheDatabaseInPlaceAfterAFailedRestore() throws Exception {
        String name = uniqueName();
        admin.create(name);
        Path backup = BackupFixtures.gzipOf(tempDir.resolve("bad2.sql.gz"),
                "CREATE TABLE `orders` (nonsense);\n");

        assertThatThrownBy(() -> engine.restore(name, backup, bytes -> { }))
                .isInstanceOf(RestoreFailedException.class);

        assertThat(admin.exists(name)).isTrue();
        admin.drop(name);
    }
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `mvn -q test -Dtest=MariaDbRestoreEngineIntegrationTest`
Expected: FAIL — compilation error, `MariaDbRestoreEngine` does not exist. (If the whole class is reported as skipped, the `mariadb` binary is missing from PATH — install the MariaDB client before continuing this task.)

- [ ] **Step 4: Write the engine**

Create `src/main/java/com/example/dbmgr/provider/mariadb/MariaDbRestoreEngine.java`:

```java
package com.example.dbmgr.provider.mariadb;

import com.example.dbmgr.config.MariaDbProperties;
import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.core.DatabaseNameValidator;
import com.example.dbmgr.core.exception.RestoreFailedException;
import com.example.dbmgr.process.CommandResult;
import com.example.dbmgr.process.CommandRunner;
import com.example.dbmgr.process.CountingInputStream;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.RestoreEngine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.function.LongConsumer;
import java.util.zip.GZIPInputStream;

@Component
public class MariaDbRestoreEngine implements RestoreEngine {

    private static final Logger log = LoggerFactory.getLogger(MariaDbRestoreEngine.class);
    private static final Duration PROGRESS_INTERVAL = Duration.ofMillis(500);

    private final MariaDbProperties properties;
    private final RestoreProperties restoreProperties;
    private final CommandRunner runner;

    public MariaDbRestoreEngine(MariaDbProperties properties,
                                RestoreProperties restoreProperties,
                                CommandRunner runner) {
        this.properties = properties;
        this.restoreProperties = restoreProperties;
        this.runner = runner;
    }

    @Override
    public DbType dbType() {
        return DbType.MARIADB;
    }

    @Override
    public void restore(String databaseName, Path backupFile, LongConsumer progressListener) {
        DatabaseNameValidator.requireValid(databaseName);
        Path configFile = null;
        try {
            configFile = writeClientConfig();
            List<String> command = List.of(
                    "mariadb",
                    "--defaults-extra-file=" + configFile,
                    "--host=" + properties.host(),
                    "--port=" + properties.port(),
                    "--database=" + databaseName,
                    "--batch",
                    "--silent",
                    "--binary-mode");

            // The counter sits before decompression so progress is measured against the
            // physical file size, which is what the job's totalBytes records.
            try (InputStream raw = new BufferedInputStream(Files.newInputStream(backupFile));
                 CountingInputStream counting = new CountingInputStream(raw);
                 GZIPInputStream decompressed = new GZIPInputStream(counting)) {

                Thread reporter = startProgressReporter(counting, progressListener);
                try {
                    CommandResult result =
                            runner.run(command, decompressed, restoreProperties.timeout());
                    progressListener.accept(counting.getCount());
                    if (!result.isSuccess()) {
                        throw new RestoreFailedException(describe(result));
                    }
                } finally {
                    reporter.interrupt();
                }
            }
        } catch (IOException e) {
            throw new RestoreFailedException("Could not read backup file: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RestoreFailedException("Restore was interrupted", e);
        } finally {
            deleteQuietly(configFile);
        }
    }

    /**
     * The admin password goes into a 0600 defaults file rather than the command line, so it
     * never appears in the pod's process list.
     */
    private Path writeClientConfig() throws IOException {
        Path file = Files.createTempFile("mariadb-client-", ".cnf");
        restrictPermissions(file);
        Files.writeString(file, """
                [client]
                user=%s
                password=%s
                """.formatted(properties.adminUsername(), properties.adminPassword()));
        return file;
    }

    private static void restrictPermissions(Path file) throws IOException {
        if (file.getFileSystem().supportedFileAttributeViews().contains("posix")) {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString("rw-------"));
        }
    }

    private static Thread startProgressReporter(CountingInputStream counting, LongConsumer listener) {
        return Thread.ofVirtual().start(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    listener.accept(counting.getCount());
                    Thread.sleep(PROGRESS_INTERVAL);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static String describe(CommandResult result) {
        if (result.timedOut()) {
            return "Restore exceeded the configured timeout and the mariadb process was terminated.";
        }
        String stderr = result.stderrTail().strip();
        return "mariadb exited with code " + result.exitCode()
                + (stderr.isEmpty() ? "" : ": " + stderr);
    }

    private static void deleteQuietly(Path file) {
        if (file == null) {
            return;
        }
        try {
            Files.deleteIfExists(file);
        } catch (IOException e) {
            log.warn("Could not delete temporary client config {}: {}", file, e.getMessage());
        }
    }
}
```

- [ ] **Step 5: Run test to verify it passes**

Run: `mvn -q test -Dtest=MariaDbRestoreEngineIntegrationTest`
Expected: PASS — all five tests green.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/example/dbmgr/provider/mariadb/MariaDbRestoreEngine.java src/test/java/com/example/dbmgr/provider/mariadb src/test/java/com/example/dbmgr/testsupport/CliAvailability.java
git commit -m "feat: add MariaDB restore engine streaming gzipped dumps through the mariadb CLI"
```

---

## Task 14: MongoDB restore engine

**Files:**
- Create: `src/main/java/com/example/dbmgr/provider/mongodb/MongoRestoreEngine.java`
- Test: `src/test/java/com/example/dbmgr/provider/mongodb/MongoRestoreEngineIntegrationTest.java`

**Interfaces:**
- Consumes: `RestoreEngine`, `DbType`, `CommandRunner`, `CountingInputStream`, `MongoDbProperties`, `RestoreProperties`
- Produces: `MongoRestoreEngine implements RestoreEngine` (Spring bean)

**Requires Docker plus the `mongorestore` and `mongodump` binaries on PATH.**

The archive is fed to `mongorestore` as raw bytes — it decompresses the gzip itself via `--gzip`, unlike the MariaDB engine which decompresses in Java.

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/provider/mongodb/MongoRestoreEngineIntegrationTest.java`:

```java
package com.example.dbmgr.provider.mongodb;

import com.example.dbmgr.config.MongoDbProperties;
import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.process.CommandResult;
import com.example.dbmgr.process.CommandRunner;
import com.example.dbmgr.provider.DbType;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
@EnabledIf("com.example.dbmgr.testsupport.CliAvailability#mongorestoreAvailable")
@EnabledIf("com.example.dbmgr.testsupport.CliAvailability#mongodumpAvailable")
class MongoRestoreEngineIntegrationTest {

    @Container
    static MongoDBContainer mongo = new MongoDBContainer("mongo:8.0");

    @TempDir
    Path tempDir;

    static MongoClient client;
    static MongoDbAdmin admin;
    static MongoRestoreEngine engine;
    static CommandRunner runner;

    @BeforeAll
    static void setUp() {
        client = MongoClients.create(mongo.getConnectionString());
        admin = new MongoDbAdmin(client);
        runner = new CommandRunner();

        // Blank admin username means the engine builds a credential-free URI, which is what
        // the unauthenticated test container needs.
        MongoDbProperties properties = new MongoDbProperties(
                mongo.getHost(), mongo.getMappedPort(27017), "", "", "admin");
        RestoreProperties restoreProperties = new RestoreProperties(
                Path.of(System.getProperty("java.io.tmpdir")),
                Duration.ofMinutes(5), 1, 10, Duration.ofHours(24));

        engine = new MongoRestoreEngine(properties, restoreProperties, runner);
    }

    @AfterAll
    static void tearDown() {
        client.close();
    }

    private String uniqueName() {
        return "db_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    /** Seeds a database and dumps it to a gzipped archive, then removes the source. */
    private Path dumpAndDrop(String databaseName, int collections) throws Exception {
        for (int i = 0; i < collections; i++) {
            client.getDatabase(databaseName).getCollection("c" + i)
                    .insertOne(new Document("value", i));
        }
        Path archive = tempDir.resolve(databaseName + ".archive.gz");
        CommandResult result = runner.run(List.of(
                "mongodump",
                "--host=" + mongo.getHost(),
                "--port=" + mongo.getMappedPort(27017),
                "--db=" + databaseName,
                "--archive=" + archive,
                "--gzip"), null, Duration.ofMinutes(2));
        assertThat(result.isSuccess())
                .as("mongodump stderr: %s", result.stderrTail())
                .isTrue();
        client.getDatabase(databaseName).drop();
        return archive;
    }

    @Test
    void reportsItsDbType() {
        assertThat(engine.dbType()).isEqualTo(DbType.MONGODB);
    }

    @Test
    void restoresCollectionsWhenTheArchiveNameMatchesTheTarget() throws Exception {
        String name = uniqueName();
        Path archive = dumpAndDrop(name, 3);
        assertThat(admin.exists(name)).isFalse();

        engine.restore(name, archive, bytes -> { });

        assertThat(admin.inspect(name).objectCount()).isEqualTo(3);
        admin.drop(name);
    }

    @Test
    void reportsProgressUpToTheFullFileSize() throws Exception {
        String name = uniqueName();
        Path archive = dumpAndDrop(name, 2);
        long fileSize = Files.size(archive);

        AtomicLong lastReported = new AtomicLong();
        engine.restore(name, archive, lastReported::set);

        assertThat(lastReported.get()).isEqualTo(fileSize);
        admin.drop(name);
    }

    /**
     * Spec section 5.3: with --nsInclude scoped to the target, an archive holding a different
     * database name restores nothing at all — crucially, it must NOT resurrect the original
     * database as a side effect. The engine does not throw; detecting the empty result is the
     * orchestrator's post-restore verification (Task 15).
     */
    @Test
    void restoresNothingAndCreatesNoStrayDatabaseWhenNamesDiffer() throws Exception {
        String archivedName = uniqueName();
        String targetName = uniqueName();
        Path archive = dumpAndDrop(archivedName, 3);

        engine.restore(targetName, archive, bytes -> { });

        assertThat(admin.inspect(targetName).objectCount()).isZero();
        assertThat(admin.listDatabases())
                .as("the archive's original database must not be recreated")
                .doesNotContain(archivedName);
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=MongoRestoreEngineIntegrationTest`
Expected: FAIL — compilation error, `MongoRestoreEngine` does not exist. (A fully skipped class means `mongorestore` or `mongodump` is missing from PATH; install mongodb-database-tools before continuing.)

- [ ] **Step 3: Write the engine**

Create `src/main/java/com/example/dbmgr/provider/mongodb/MongoRestoreEngine.java`:

```java
package com.example.dbmgr.provider.mongodb;

import com.example.dbmgr.config.MongoDbProperties;
import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.core.DatabaseNameValidator;
import com.example.dbmgr.core.exception.RestoreFailedException;
import com.example.dbmgr.process.CommandResult;
import com.example.dbmgr.process.CommandRunner;
import com.example.dbmgr.process.CountingInputStream;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.RestoreEngine;
import org.springframework.stereotype.Component;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.function.LongConsumer;

@Component
public class MongoRestoreEngine implements RestoreEngine {

    private static final Duration PROGRESS_INTERVAL = Duration.ofMillis(500);

    private final MongoDbProperties properties;
    private final RestoreProperties restoreProperties;
    private final CommandRunner runner;

    public MongoRestoreEngine(MongoDbProperties properties,
                              RestoreProperties restoreProperties,
                              CommandRunner runner) {
        this.properties = properties;
        this.restoreProperties = restoreProperties;
        this.runner = runner;
    }

    @Override
    public DbType dbType() {
        return DbType.MONGODB;
    }

    @Override
    public void restore(String databaseName, Path backupFile, LongConsumer progressListener) {
        DatabaseNameValidator.requireValid(databaseName);

        List<String> command = List.of(
                "mongorestore",
                "--uri=" + buildUri(),
                "--archive",
                "--gzip",
                "--nsInclude=" + databaseName + ".*");

        // The archive is passed through untouched; mongorestore handles the gzip layer, so
        // the byte counter already measures physical file bytes.
        try (InputStream raw = new BufferedInputStream(Files.newInputStream(backupFile));
             CountingInputStream counting = new CountingInputStream(raw)) {

            Thread reporter = startProgressReporter(counting, progressListener);
            try {
                CommandResult result = runner.run(command, counting, restoreProperties.timeout());
                progressListener.accept(counting.getCount());
                if (!result.isSuccess()) {
                    throw new RestoreFailedException(describe(result));
                }
            } finally {
                reporter.interrupt();
            }
        } catch (IOException e) {
            throw new RestoreFailedException("Could not read backup file: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RestoreFailedException("Restore was interrupted", e);
        }
    }

    /**
     * mongorestore accepts credentials only through the URI, so unlike the MariaDB engine the
     * password is visible in the pod's process list. This is an accepted risk for a
     * single-tenant pod and is recorded in spec section 12.4.
     */
    private String buildUri() {
        StringBuilder uri = new StringBuilder("mongodb://");
        if (properties.adminUsername() != null && !properties.adminUsername().isBlank()) {
            uri.append(encode(properties.adminUsername()))
                    .append(':')
                    .append(encode(properties.adminPassword()))
                    .append('@');
        }
        uri.append(properties.host()).append(':').append(properties.port()).append('/');
        if (properties.adminUsername() != null && !properties.adminUsername().isBlank()) {
            uri.append("?authSource=").append(encode(properties.authDatabase()));
        }
        return uri.toString();
    }

    private static String encode(String value) {
        // URLEncoder targets form encoding, where space becomes '+'; URIs need %20.
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static Thread startProgressReporter(CountingInputStream counting, LongConsumer listener) {
        return Thread.ofVirtual().start(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    listener.accept(counting.getCount());
                    Thread.sleep(PROGRESS_INTERVAL);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private static String describe(CommandResult result) {
        if (result.timedOut()) {
            return "Restore exceeded the configured timeout and the mongorestore process was terminated.";
        }
        String stderr = result.stderrTail().strip();
        return "mongorestore exited with code " + result.exitCode()
                + (stderr.isEmpty() ? "" : ": " + stderr);
    }
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `mvn -q test -Dtest=MongoRestoreEngineIntegrationTest`
Expected: PASS — all four tests green.

- [ ] **Step 5: Commit**

```bash
git add src/main/java/com/example/dbmgr/provider/mongodb/MongoRestoreEngine.java src/test/java/com/example/dbmgr/provider/mongodb/MongoRestoreEngineIntegrationTest.java
git commit -m "feat: add MongoDB restore engine with nsInclude scoping"
```

---

## Task 15: Restore orchestrator

**Files:**
- Create: `src/main/java/com/example/dbmgr/core/RestoreOrchestrator.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/QueueFullException.java`
- Modify: `src/main/java/com/example/dbmgr/config/ExecutorConfig.java` (add the executor bean)
- Test: `src/test/java/com/example/dbmgr/testsupport/FakeDatabaseAdmin.java`
- Test: `src/test/java/com/example/dbmgr/testsupport/FakeRestoreEngine.java`
- Test: `src/test/java/com/example/dbmgr/testsupport/TestExecutors.java`
- Test: `src/test/java/com/example/dbmgr/core/RestoreOrchestratorTest.java`

**Interfaces:**
- Consumes: `ProviderRegistry` (Task 10), `JobRegistry` (Task 8), `UploadStore` (Task 9), `RestoreProperties` (Task 2)
- Produces:
  - `RestoreOrchestrator` bean with `void submit(String jobId, DbType dbType, String databaseName, Path backupFile)` throwing `QueueFullException`
  - `QueueFullException()` with a fixed message
  - Bean `ExecutorService restoreExecutor`
  - Test doubles `FakeDatabaseAdmin`, `FakeRestoreEngine`, `TestExecutors.sameThread()`, `TestExecutors.alwaysRejecting()` — all reused by Task 16

- [ ] **Step 1: Write the test doubles**

Create `src/test/java/com/example/dbmgr/testsupport/FakeDatabaseAdmin.java`:

```java
package com.example.dbmgr.testsupport;

import com.example.dbmgr.provider.DatabaseAdmin;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** In-memory DatabaseAdmin that records every call so tests can assert on ordering. */
public class FakeDatabaseAdmin implements DatabaseAdmin {

    private final DbType dbType;

    public final Map<String, DatabaseStats> databases = new LinkedHashMap<>();
    /** username -> database the user was created against. */
    public final Map<String, String> users = new LinkedHashMap<>();
    public final List<String> operations = new ArrayList<>();

    public FakeDatabaseAdmin(DbType dbType) {
        this.dbType = dbType;
    }

    @Override
    public DbType dbType() {
        return dbType;
    }

    @Override
    public boolean exists(String databaseName) {
        return databases.containsKey(databaseName) || users.containsValue(databaseName);
    }

    @Override
    public void create(String databaseName) {
        operations.add("create:" + databaseName);
        databases.put(databaseName, new DatabaseStats(0, 0));
    }

    @Override
    public void drop(String databaseName) {
        operations.add("drop:" + databaseName);
        databases.remove(databaseName);
    }

    @Override
    public void createUser(String databaseName, String username, String password) {
        operations.add("createUser:" + username + "@" + databaseName);
        users.put(username, databaseName);
    }

    @Override
    public void dropUser(String databaseName, String username) {
        operations.add("dropUser:" + username + "@" + databaseName);
        users.remove(username);
    }

    @Override
    public DatabaseStats inspect(String databaseName) {
        return databases.getOrDefault(databaseName, new DatabaseStats(0, 0));
    }

    @Override
    public List<String> listDatabases() {
        return List.copyOf(databases.keySet());
    }

    /** Lets a test pretend a restore populated the database. */
    public void setStats(String databaseName, long sizeBytes, long objectCount) {
        databases.put(databaseName, new DatabaseStats(sizeBytes, objectCount));
    }
}
```

Create `src/test/java/com/example/dbmgr/testsupport/FakeRestoreEngine.java`:

```java
package com.example.dbmgr.testsupport;

import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.RestoreEngine;

import java.nio.file.Path;
import java.util.function.LongConsumer;

public class FakeRestoreEngine implements RestoreEngine {

    private final DbType dbType;

    /** When set, restore() throws this instead of succeeding. */
    public RuntimeException failure;
    /** Bytes reported through the progress listener before returning. */
    public long bytesToReport = 100L;
    /** Runs just before returning, so a test can simulate the effect on the database. */
    public Runnable sideEffect = () -> { };
    public int invocations;

    public FakeRestoreEngine(DbType dbType) {
        this.dbType = dbType;
    }

    @Override
    public DbType dbType() {
        return dbType;
    }

    @Override
    public void restore(String databaseName, Path backupFile, LongConsumer progressListener) {
        invocations++;
        progressListener.accept(bytesToReport);
        if (failure != null) {
            throw failure;
        }
        sideEffect.run();
    }
}
```

Create `src/test/java/com/example/dbmgr/testsupport/TestExecutors.java`:

```java
package com.example.dbmgr.testsupport;

import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

public final class TestExecutors {

    private TestExecutors() {
    }

    /** Runs submitted work inline, so tests observe the finished job without waiting. */
    public static ExecutorService sameThread() {
        return new AbstractExecutorService() {
            private volatile boolean shutdown;

            @Override public void shutdown() { shutdown = true; }
            @Override public List<Runnable> shutdownNow() { shutdown = true; return List.of(); }
            @Override public boolean isShutdown() { return shutdown; }
            @Override public boolean isTerminated() { return shutdown; }
            @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
            @Override public void execute(Runnable command) { command.run(); }
        };
    }

    /** Stands in for a full queue. */
    public static ExecutorService alwaysRejecting() {
        return new AbstractExecutorService() {
            @Override public void shutdown() { }
            @Override public List<Runnable> shutdownNow() { return List.of(); }
            @Override public boolean isShutdown() { return false; }
            @Override public boolean isTerminated() { return false; }
            @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
            @Override public void execute(Runnable command) {
                throw new RejectedExecutionException("queue full");
            }
        };
    }
}
```

- [ ] **Step 2: Write the failing test**

Create `src/test/java/com/example/dbmgr/core/RestoreOrchestratorTest.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.core.exception.QueueFullException;
import com.example.dbmgr.core.exception.RestoreFailedException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.JobStatus;
import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.ProviderRegistry;
import com.example.dbmgr.testsupport.FakeDatabaseAdmin;
import com.example.dbmgr.testsupport.FakeRestoreEngine;
import com.example.dbmgr.testsupport.TestExecutors;
import com.example.dbmgr.upload.UploadStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RestoreOrchestratorTest {

    @TempDir
    Path tempDir;

    private FakeDatabaseAdmin admin;
    private FakeRestoreEngine engine;
    private JobRegistry jobs;
    private UploadStore uploads;
    private ProviderRegistry providers;
    private Path backupFile;

    @BeforeEach
    void setUp() throws IOException {
        admin = new FakeDatabaseAdmin(DbType.MARIADB);
        engine = new FakeRestoreEngine(DbType.MARIADB);
        providers = new ProviderRegistry(List.of(admin), List.of(engine));
        jobs = new JobRegistry(Clock.systemUTC());
        uploads = new UploadStore(new RestoreProperties(
                tempDir.resolve("uploads"), Duration.ofMinutes(30), 1, 10, Duration.ofHours(24)));
        backupFile = Files.writeString(tempDir.resolve("uploads").resolve("job.dump"), "payload");
    }

    private RestoreOrchestrator orchestrator(java.util.concurrent.ExecutorService executor) {
        return new RestoreOrchestrator(providers, jobs, uploads, executor);
    }

    @Test
    void marksJobSucceededWhenRestorePopulatesTheDatabase() {
        admin.create("orders");
        engine.sideEffect = () -> admin.setStats("orders", 4096, 3);
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 7L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        assertThat(jobs.require(job.jobId()).status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(engine.invocations).isEqualTo(1);
    }

    @Test
    void deletesTheTemporaryBackupAfterSuccess() {
        admin.create("orders");
        engine.sideEffect = () -> admin.setStats("orders", 4096, 3);
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 7L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        assertThat(backupFile).doesNotExist();
    }

    @Test
    void recordsProgressReportedByTheEngine() {
        admin.create("orders");
        engine.bytesToReport = 4242L;
        engine.sideEffect = () -> admin.setStats("orders", 4096, 3);
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 10_000L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        assertThat(jobs.require(job.jobId()).bytesSent()).isEqualTo(4242L);
    }

    @Test
    void marksJobFailedWithTheEngineErrorMessage() {
        admin.create("orders");
        engine.failure = new RestoreFailedException("mariadb exited with code 1: ERROR 1064");
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 7L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        RestoreJob finished = jobs.require(job.jobId());
        assertThat(finished.status()).isEqualTo(JobStatus.FAILED);
        assertThat(finished.error()).contains("ERROR 1064");
    }

    /** Spec section 6.4: a failed restore must leave the half-populated database in place. */
    @Test
    void doesNotDropTheDatabaseAfterAFailedRestore() {
        admin.create("orders");
        engine.failure = new RestoreFailedException("boom");
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 7L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        assertThat(admin.exists("orders")).isTrue();
        assertThat(admin.operations).doesNotContain("drop:orders");
    }

    @Test
    void deletesTheTemporaryBackupAfterFailure() {
        admin.create("orders");
        engine.failure = new RestoreFailedException("boom");
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 7L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        assertThat(backupFile).doesNotExist();
    }

    /**
     * Spec section 5.4: the restore binary can exit 0 having written nothing — most often
     * because the archive holds a different database name. Bytes in but no objects out is a
     * failure regardless of the exit code.
     */
    @Test
    void marksJobFailedWhenRestoreProducedNoObjects() {
        admin.create("orders");
        engine.bytesToReport = 5000L;
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 5000L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        RestoreJob finished = jobs.require(job.jobId());
        assertThat(finished.status()).isEqualTo(JobStatus.FAILED);
        assertThat(finished.error())
                .contains("orders")
                .contains("different database name");
    }

    @Test
    void doesNotApplyTheEmptyResultGuardWhenNoBytesWereSent() {
        admin.create("orders");
        engine.bytesToReport = 0L;
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 0L);

        orchestrator(TestExecutors.sameThread())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile);

        assertThat(jobs.require(job.jobId()).status()).isEqualTo(JobStatus.SUCCEEDED);
    }

    @Test
    void translatesExecutorRejectionIntoQueueFull() {
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 7L);

        assertThatThrownBy(() -> orchestrator(TestExecutors.alwaysRejecting())
                .submit(job.jobId(), DbType.MARIADB, "orders", backupFile))
                .isInstanceOf(QueueFullException.class);
    }
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `mvn -q test -Dtest=RestoreOrchestratorTest`
Expected: FAIL — compilation error, `RestoreOrchestrator` and `QueueFullException` do not exist.

- [ ] **Step 4: Write the exception**

Create `src/main/java/com/example/dbmgr/core/exception/QueueFullException.java`:

```java
package com.example.dbmgr.core.exception;

public class QueueFullException extends RuntimeException {

    public QueueFullException() {
        super("Too many restores are queued. Retry once an in-flight restore has finished.");
    }
}
```

- [ ] **Step 5: Write the orchestrator**

Create `src/main/java/com/example/dbmgr/core/RestoreOrchestrator.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.core.exception.QueueFullException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.ProviderRegistry;
import com.example.dbmgr.upload.UploadStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;

/**
 * Runs restores off the request thread. Ownership of the temporary backup file transfers to
 * this class on a successful submit — it is deleted once the restore ends, either way.
 */
@Component
public class RestoreOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(RestoreOrchestrator.class);

    private final ProviderRegistry providers;
    private final JobRegistry jobs;
    private final UploadStore uploads;
    private final ExecutorService executor;

    public RestoreOrchestrator(ProviderRegistry providers,
                               JobRegistry jobs,
                               UploadStore uploads,
                               ExecutorService restoreExecutor) {
        this.providers = providers;
        this.jobs = jobs;
        this.uploads = uploads;
        this.executor = restoreExecutor;
    }

    public void submit(String jobId, DbType dbType, String databaseName, Path backupFile) {
        try {
            executor.execute(() -> run(jobId, dbType, databaseName, backupFile));
        } catch (RejectedExecutionException e) {
            throw new QueueFullException();
        }
    }

    private void run(String jobId, DbType dbType, String databaseName, Path backupFile) {
        jobs.markRunning(jobId);
        try {
            providers.engineFor(dbType)
                    .restore(databaseName, backupFile, bytes -> jobs.updateProgress(jobId, bytes));
            verifyRestoreProducedObjects(jobId, dbType, databaseName);
        } catch (RuntimeException e) {
            log.warn("Restore job {} for {} '{}' failed: {}",
                    jobId, dbType, databaseName, e.getMessage());
            jobs.markFailed(jobId, e.getMessage());
        } finally {
            uploads.delete(backupFile);
        }
    }

    /**
     * mongorestore exits 0 when --nsInclude matches nothing, and a malformed dump can leave a
     * database empty without a non-zero exit code. Bytes consumed but no objects created is
     * therefore treated as a failure whatever the process reported.
     */
    private void verifyRestoreProducedObjects(String jobId, DbType dbType, String databaseName) {
        RestoreJob job = jobs.require(jobId);
        DatabaseStats stats = providers.adminFor(dbType).inspect(databaseName);
        if (job.bytesSent() > 0 && stats.objectCount() == 0) {
            jobs.markFailed(jobId, emptyResultMessage(dbType, databaseName));
        } else {
            jobs.markSucceeded(jobId);
        }
    }

    private static String emptyResultMessage(DbType dbType, String databaseName) {
        String objects = dbType == DbType.MONGODB ? "collections" : "tables";
        return "Restore produced no " + objects + " in '" + databaseName
                + "'. The backup likely contains a different database name. "
                + "Re-dump with the matching name, or use mongorestore --nsFrom/--nsTo manually.";
    }
}
```

- [ ] **Step 6: Add the executor bean**

Modify `src/main/java/com/example/dbmgr/config/ExecutorConfig.java` to add the bounded executor alongside the existing `clock()` bean:

```java
package com.example.dbmgr.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Configuration
public class ExecutorConfig {

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * Restores run serially by default so two large imports never contend for the same
     * database server. A bounded queue with AbortPolicy is what surfaces HTTP 429 rather
     * than letting work pile up without limit.
     */
    @Bean(destroyMethod = "shutdown")
    ExecutorService restoreExecutor(RestoreProperties properties) {
        AtomicInteger counter = new AtomicInteger();
        return new ThreadPoolExecutor(
                properties.concurrency(),
                properties.concurrency(),
                0L, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(properties.queueCapacity()),
                runnable -> new Thread(runnable, "restore-" + counter.incrementAndGet()),
                new ThreadPoolExecutor.AbortPolicy());
    }
}
```

- [ ] **Step 7: Run test to verify it passes**

Run: `mvn -q test -Dtest=RestoreOrchestratorTest`
Expected: PASS — all nine tests green.

- [ ] **Step 8: Commit**

```bash
git add src/main/java/com/example/dbmgr/core src/main/java/com/example/dbmgr/config/ExecutorConfig.java src/test/java/com/example/dbmgr/core src/test/java/com/example/dbmgr/testsupport
git commit -m "feat: add restore orchestrator with post-restore verification and queue limits"
```

---

## Task 16: Provisioning and query services

**Files:**
- Create: `src/main/java/com/example/dbmgr/core/ProvisionCommand.java`
- Create: `src/main/java/com/example/dbmgr/core/ProvisionOutcome.java`
- Create: `src/main/java/com/example/dbmgr/core/DatabaseDescription.java`
- Create: `src/main/java/com/example/dbmgr/core/DatabaseProvisioningService.java`
- Create: `src/main/java/com/example/dbmgr/core/DatabaseQueryService.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/DatabaseAlreadyExistsException.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/DatabaseNotFoundException.java`
- Create: `src/main/java/com/example/dbmgr/core/exception/RestoreInProgressException.java`
- Modify: `src/test/java/com/example/dbmgr/testsupport/BackupFixtures.java` (add `gzipBytes`)
- Test: `src/test/java/com/example/dbmgr/core/DatabaseProvisioningServiceTest.java`
- Test: `src/test/java/com/example/dbmgr/core/DatabaseQueryServiceTest.java`

**Interfaces:**
- Consumes: `ProviderRegistry`, `JobRegistry`, `UploadStore`, `RestoreOrchestrator`, `CredentialGenerator`, `BackupInspector`, `DatabaseNameValidator`, `MariaDbProperties`, `MongoDbProperties`
- Produces:
  - `record ProvisionCommand(String databaseName, boolean overwrite, boolean createUser, String username)`
  - `record ProvisionOutcome(String jobId, String username, String password, String host, int port)`
  - `record DatabaseDescription(DbType dbType, String databaseName, boolean exists, DatabaseStats stats, RestoreJob restore)`
  - `DatabaseProvisioningService.provision(DbType, ProvisionCommand, MultipartFile backup)` returning `ProvisionOutcome`; `DatabaseProvisioningService.delete(DbType, String databaseName, String username)`
  - `DatabaseQueryService.describe(DbType, String)` returning `DatabaseDescription`; `DatabaseQueryService.list(DbType)` returning `List<DatabaseDescription>`

- [ ] **Step 1: Extend the backup fixture helper**

Add to `src/test/java/com/example/dbmgr/testsupport/BackupFixtures.java`:

```java
    /** Returns {@code content} gzip-compressed, for building MockMultipartFile payloads. */
    public static byte[] gzipBytes(String content) throws IOException {
        java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(buffer)) {
            gzip.write(content.getBytes(StandardCharsets.UTF_8));
        }
        return buffer.toByteArray();
    }
```

- [ ] **Step 2: Write the failing provisioning test**

Create `src/test/java/com/example/dbmgr/core/DatabaseProvisioningServiceTest.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.config.MariaDbProperties;
import com.example.dbmgr.config.MongoDbProperties;
import com.example.dbmgr.config.RestoreProperties;
import com.example.dbmgr.core.exception.DatabaseAlreadyExistsException;
import com.example.dbmgr.core.exception.DatabaseNotFoundException;
import com.example.dbmgr.core.exception.InvalidBackupException;
import com.example.dbmgr.core.exception.InvalidDatabaseNameException;
import com.example.dbmgr.core.exception.QueueFullException;
import com.example.dbmgr.core.exception.RestoreInProgressException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.JobStatus;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.ProviderRegistry;
import com.example.dbmgr.testsupport.BackupFixtures;
import com.example.dbmgr.testsupport.FakeDatabaseAdmin;
import com.example.dbmgr.testsupport.FakeRestoreEngine;
import com.example.dbmgr.testsupport.TestExecutors;
import com.example.dbmgr.upload.UploadStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatabaseProvisioningServiceTest {

    private static final String VALID_SQL = """
            CREATE TABLE `orders` (`id` INT NOT NULL PRIMARY KEY);
            INSERT INTO `orders` VALUES (1);
            """;

    @TempDir
    Path tempDir;

    private FakeDatabaseAdmin mariaAdmin;
    private FakeDatabaseAdmin mongoAdmin;
    private FakeRestoreEngine mariaEngine;
    private FakeRestoreEngine mongoEngine;
    private JobRegistry jobs;
    private UploadStore uploads;
    private ProviderRegistry providers;
    private Path workDir;

    @BeforeEach
    void setUp() throws IOException {
        mariaAdmin = new FakeDatabaseAdmin(DbType.MARIADB);
        mongoAdmin = new FakeDatabaseAdmin(DbType.MONGODB);
        mariaEngine = new FakeRestoreEngine(DbType.MARIADB);
        mongoEngine = new FakeRestoreEngine(DbType.MONGODB);
        providers = new ProviderRegistry(
                List.of(mariaAdmin, mongoAdmin), List.of(mariaEngine, mongoEngine));
        jobs = new JobRegistry(Clock.systemUTC());
        workDir = tempDir.resolve("uploads");
        uploads = new UploadStore(new RestoreProperties(
                workDir, Duration.ofMinutes(30), 1, 10, Duration.ofHours(24)));
    }

    private DatabaseProvisioningService service(ExecutorService executor) {
        RestoreOrchestrator orchestrator =
                new RestoreOrchestrator(providers, jobs, uploads, executor);
        return new DatabaseProvisioningService(
                providers, jobs, uploads, orchestrator, new CredentialGenerator(),
                new MariaDbProperties("mariadb.myns", 3306, "root", "pw"),
                new MongoDbProperties("mongodb.myns", 27017, "root", "pw", "admin"));
    }

    private DatabaseProvisioningService service() {
        return service(TestExecutors.sameThread());
    }

    private MultipartFile gzipBackup(String content) throws IOException {
        return new MockMultipartFile("backup", "dump.sql.gz",
                "application/octet-stream", BackupFixtures.gzipBytes(content));
    }

    private ProvisionCommand command(String name) {
        return new ProvisionCommand(name, false, true, null);
    }

    @Test
    void createsDatabaseAndUserWithoutBackup() {
        ProvisionOutcome outcome = service().provision(DbType.MARIADB, command("orders"), null);

        assertThat(outcome.jobId()).isNull();
        assertThat(outcome.username()).isEqualTo("orders");
        assertThat(outcome.password()).matches("^[A-Za-z0-9]{32}$");
        assertThat(outcome.host()).isEqualTo("mariadb.myns");
        assertThat(outcome.port()).isEqualTo(3306);
        assertThat(mariaAdmin.databases).containsKey("orders");
        assertThat(mariaAdmin.users).containsEntry("orders", "orders");
    }

    @Test
    void usesTheMongoPropertiesForMongoTargets() {
        ProvisionOutcome outcome = service().provision(DbType.MONGODB, command("orders"), null);

        assertThat(outcome.host()).isEqualTo("mongodb.myns");
        assertThat(outcome.port()).isEqualTo(27017);
    }

    @Test
    void honoursACustomUsername() {
        ProvisionOutcome outcome = service().provision(
                DbType.MARIADB, new ProvisionCommand("orders", false, true, "app_user"), null);

        assertThat(outcome.username()).isEqualTo("app_user");
        assertThat(mariaAdmin.users).containsEntry("app_user", "orders");
    }

    @Test
    void skipsUserCreationWhenNotRequested() {
        ProvisionOutcome outcome = service().provision(
                DbType.MARIADB, new ProvisionCommand("orders", false, false, null), null);

        assertThat(outcome.username()).isNull();
        assertThat(outcome.password()).isNull();
        assertThat(mariaAdmin.users).isEmpty();
    }

    @Test
    void rejectsInvalidDatabaseName() {
        assertThatThrownBy(() -> service().provision(DbType.MARIADB, command("my-db"), null))
                .isInstanceOf(InvalidDatabaseNameException.class);
        assertThat(mariaAdmin.databases).isEmpty();
    }

    @Test
    void rejectsInvalidCustomUsername() {
        assertThatThrownBy(() -> service().provision(
                DbType.MARIADB, new ProvisionCommand("orders", false, true, "bad-user"), null))
                .isInstanceOf(InvalidDatabaseNameException.class);
        assertThat(mariaAdmin.databases).isEmpty();
    }

    @Test
    void rejectsExistingDatabaseWithoutOverwrite() {
        mariaAdmin.create("orders");
        mariaAdmin.operations.clear();

        assertThatThrownBy(() -> service().provision(DbType.MARIADB, command("orders"), null))
                .isInstanceOf(DatabaseAlreadyExistsException.class);
        assertThat(mariaAdmin.operations).isEmpty();
    }

    @Test
    void overwriteDropsUserAndDatabaseBeforeRecreating() {
        mariaAdmin.create("orders");
        mariaAdmin.createUser("orders", "orders", "old");
        mariaAdmin.operations.clear();

        service().provision(DbType.MARIADB,
                new ProvisionCommand("orders", true, true, null), null);

        assertThat(mariaAdmin.operations).containsExactly(
                "dropUser:orders@orders",
                "drop:orders",
                "create:orders",
                "createUser:orders@orders");
    }

    @Test
    void rejectsUncompressedBackup() {
        MultipartFile plain = new MockMultipartFile("backup", "dump.sql",
                "application/octet-stream", VALID_SQL.getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> service().provision(DbType.MARIADB, command("orders"), plain))
                .isInstanceOf(InvalidBackupException.class)
                .hasMessageContaining("gzip");
        assertThat(mariaAdmin.databases).isEmpty();
    }

    @Test
    void rejectsMariaDbBackupContainingDatabaseLevelStatements() throws IOException {
        MultipartFile backup = gzipBackup("USE `legacy`;\n" + VALID_SQL);

        assertThatThrownBy(() -> service().provision(DbType.MARIADB, command("orders"), backup))
                .isInstanceOf(InvalidBackupException.class)
                .hasMessageContaining("--databases");
        assertThat(mariaAdmin.databases).isEmpty();
    }

    /** The SQL pre-scan is MariaDB-specific; a Mongo archive must not be parsed as SQL. */
    @Test
    void doesNotApplyTheSqlScanToMongoBackups() throws IOException {
        MultipartFile backup = gzipBackup("USE `legacy`;\n");
        mongoEngine.sideEffect = () -> mongoAdmin.setStats("orders", 100, 2);

        ProvisionOutcome outcome = service().provision(DbType.MONGODB, command("orders"), backup);

        assertThat(outcome.jobId()).isNotNull();
    }

    @Test
    void leavesNoTemporaryFileBehindWhenTheBackupIsRejected() {
        MultipartFile plain = new MockMultipartFile("backup", "dump.sql",
                "application/octet-stream", VALID_SQL.getBytes(StandardCharsets.UTF_8));

        assertThatThrownBy(() -> service().provision(DbType.MARIADB, command("orders"), plain))
                .isInstanceOf(InvalidBackupException.class);

        assertThat(workDir).isEmptyDirectory();
    }

    @Test
    void registersARestoreJobWhenABackupIsSupplied() throws IOException {
        mariaEngine.sideEffect = () -> mariaAdmin.setStats("orders", 4096, 1);

        ProvisionOutcome outcome =
                service().provision(DbType.MARIADB, command("orders"), gzipBackup(VALID_SQL));

        assertThat(outcome.jobId()).isNotNull();
        assertThat(jobs.require(outcome.jobId()).status()).isEqualTo(JobStatus.SUCCEEDED);
        assertThat(mariaEngine.invocations).isEqualTo(1);
    }

    @Test
    void rollsBackDatabaseAndUserWhenTheQueueIsFull() throws IOException {
        DatabaseProvisioningService service = service(TestExecutors.alwaysRejecting());

        assertThatThrownBy(() ->
                service.provision(DbType.MARIADB, command("orders"), gzipBackup(VALID_SQL)))
                .isInstanceOf(QueueFullException.class);

        assertThat(mariaAdmin.databases).isEmpty();
        assertThat(mariaAdmin.users).isEmpty();
        assertThat(jobs.findLatestFor(DbType.MARIADB, "orders")).isEmpty();
        assertThat(workDir).isEmptyDirectory();
    }

    @Test
    void deleteDropsUserAndDatabase() {
        service().provision(DbType.MARIADB, command("orders"), null);
        mariaAdmin.operations.clear();

        service().delete(DbType.MARIADB, "orders", null);

        assertThat(mariaAdmin.operations).containsExactly(
                "dropUser:orders@orders", "drop:orders");
        assertThat(mariaAdmin.exists("orders")).isFalse();
    }

    @Test
    void deleteUsesTheSuppliedCustomUsername() {
        service().provision(DbType.MARIADB,
                new ProvisionCommand("orders", false, true, "app_user"), null);
        mariaAdmin.operations.clear();

        service().delete(DbType.MARIADB, "orders", "app_user");

        assertThat(mariaAdmin.operations).contains("dropUser:app_user@orders");
        assertThat(mariaAdmin.users).isEmpty();
    }

    @Test
    void deleteRejectsWhileARestoreIsRunning() {
        mariaAdmin.create("orders");
        jobs.create(DbType.MARIADB, "orders", 100L);

        assertThatThrownBy(() -> service().delete(DbType.MARIADB, "orders", null))
                .isInstanceOf(RestoreInProgressException.class);
        assertThat(mariaAdmin.exists("orders")).isTrue();
    }

    @Test
    void deleteReportsNotFoundForAnAbsentDatabase() {
        assertThatThrownBy(() -> service().delete(DbType.MARIADB, "orders", null))
                .isInstanceOf(DatabaseNotFoundException.class);
    }

    @Test
    void deleteRejectsInvalidNames() {
        assertThatThrownBy(() -> service().delete(DbType.MARIADB, "my-db", null))
                .isInstanceOf(InvalidDatabaseNameException.class);
    }

    @Test
    void keepsTheStoredBackupOutOfTheWorkDirectoryAfterASuccessfulRestore() throws IOException {
        mariaEngine.sideEffect = () -> mariaAdmin.setStats("orders", 4096, 1);

        service().provision(DbType.MARIADB, command("orders"), gzipBackup(VALID_SQL));

        assertThat(Files.list(workDir).toList()).isEmpty();
    }
}
```

- [ ] **Step 3: Run test to verify it fails**

Run: `mvn -q test -Dtest=DatabaseProvisioningServiceTest`
Expected: FAIL — compilation error, `DatabaseProvisioningService`, `ProvisionCommand`, and `ProvisionOutcome` do not exist.

- [ ] **Step 4: Write the value types and exceptions**

Create `src/main/java/com/example/dbmgr/core/ProvisionCommand.java`:

```java
package com.example.dbmgr.core;

/**
 * @param username null or blank means "use the database name"
 */
public record ProvisionCommand(
        String databaseName,
        boolean overwrite,
        boolean createUser,
        String username
) {
}
```

Create `src/main/java/com/example/dbmgr/core/ProvisionOutcome.java`:

```java
package com.example.dbmgr.core;

/**
 * @param jobId    null when no backup was supplied — nothing runs asynchronously
 * @param username null when user creation was not requested
 * @param password returned exactly once; never stored in plaintext by this service
 */
public record ProvisionOutcome(
        String jobId,
        String username,
        String password,
        String host,
        int port
) {
}
```

Create `src/main/java/com/example/dbmgr/core/exception/DatabaseAlreadyExistsException.java`:

```java
package com.example.dbmgr.core.exception;

public class DatabaseAlreadyExistsException extends RuntimeException {

    public DatabaseAlreadyExistsException(String databaseName) {
        super("Database '" + databaseName + "' already exists. Pass overwrite=true to replace it.");
    }
}
```

Create `src/main/java/com/example/dbmgr/core/exception/DatabaseNotFoundException.java`:

```java
package com.example.dbmgr.core.exception;

import com.example.dbmgr.provider.DbType;

public class DatabaseNotFoundException extends RuntimeException {

    public DatabaseNotFoundException(DbType dbType, String databaseName) {
        super("No " + dbType.pathValue() + " database named '" + databaseName + "'.");
    }
}
```

Create `src/main/java/com/example/dbmgr/core/exception/RestoreInProgressException.java`:

```java
package com.example.dbmgr.core.exception;

public class RestoreInProgressException extends RuntimeException {

    public RestoreInProgressException(String databaseName) {
        super("A restore is still running for database '" + databaseName
                + "'. Wait for it to finish before deleting or replacing the database.");
    }
}
```

- [ ] **Step 5: Write DatabaseProvisioningService**

Create `src/main/java/com/example/dbmgr/core/DatabaseProvisioningService.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.config.MariaDbProperties;
import com.example.dbmgr.config.MongoDbProperties;
import com.example.dbmgr.core.exception.DatabaseAlreadyExistsException;
import com.example.dbmgr.core.exception.DatabaseNotFoundException;
import com.example.dbmgr.core.exception.InvalidBackupException;
import com.example.dbmgr.core.exception.RestoreInProgressException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DatabaseAdmin;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.ProviderRegistry;
import com.example.dbmgr.upload.UploadStore;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.UUID;

/**
 * Implements the synchronous half of database creation, in the order fixed by spec section
 * 6.2: validate, store and inspect the backup, resolve conflicts, create the database and
 * user, then hand the restore to the orchestrator.
 */
@Service
public class DatabaseProvisioningService {

    private static final String GZIP_REQUIRED_MESSAGE =
            "Backup must be gzip-compressed. "
                    + "MariaDB: mysqldump <db> | gzip > backup.sql.gz. "
                    + "MongoDB: mongodump --db <db> --archive --gzip > backup.archive.gz";

    private static final String DATABASE_LEVEL_STATEMENT_MESSAGE =
            "Backup contains database-level statements (USE / CREATE DATABASE) which would "
                    + "override the target database name. Re-dump without --databases: "
                    + "mysqldump <db> | gzip > backup.sql.gz";

    private final ProviderRegistry providers;
    private final JobRegistry jobs;
    private final UploadStore uploads;
    private final RestoreOrchestrator orchestrator;
    private final CredentialGenerator credentials;
    private final MariaDbProperties mariaDbProperties;
    private final MongoDbProperties mongoDbProperties;

    public DatabaseProvisioningService(ProviderRegistry providers,
                                       JobRegistry jobs,
                                       UploadStore uploads,
                                       RestoreOrchestrator orchestrator,
                                       CredentialGenerator credentials,
                                       MariaDbProperties mariaDbProperties,
                                       MongoDbProperties mongoDbProperties) {
        this.providers = providers;
        this.jobs = jobs;
        this.uploads = uploads;
        this.orchestrator = orchestrator;
        this.credentials = credentials;
        this.mariaDbProperties = mariaDbProperties;
        this.mongoDbProperties = mongoDbProperties;
    }

    public ProvisionOutcome provision(DbType dbType, ProvisionCommand command, MultipartFile backup) {
        DatabaseNameValidator.requireValid(command.databaseName());
        String username = resolveUsername(command);
        if (username != null) {
            DatabaseNameValidator.requireValid(username);
        }

        DatabaseAdmin admin = providers.adminFor(dbType);
        Path stored = null;
        try {
            if (backup != null && !backup.isEmpty()) {
                stored = uploads.store(backup, UUID.randomUUID().toString());
                validateBackup(dbType, stored);
            }

            if (admin.exists(command.databaseName())) {
                if (!command.overwrite()) {
                    throw new DatabaseAlreadyExistsException(command.databaseName());
                }
                if (jobs.hasRunningJobFor(dbType, command.databaseName())) {
                    throw new RestoreInProgressException(command.databaseName());
                }
                if (username != null) {
                    admin.dropUser(command.databaseName(), username);
                }
                admin.drop(command.databaseName());
            }

            admin.create(command.databaseName());

            String password = null;
            if (username != null) {
                password = credentials.generatePassword();
                admin.createUser(command.databaseName(), username, password);
            }

            if (stored == null) {
                return new ProvisionOutcome(null, username, password,
                        hostFor(dbType), portFor(dbType));
            }

            RestoreJob job = jobs.create(dbType, command.databaseName(), backup.getSize());
            try {
                orchestrator.submit(job.jobId(), dbType, command.databaseName(), stored);
            } catch (RuntimeException e) {
                jobs.remove(job.jobId());
                rollback(admin, command.databaseName(), username);
                throw e;
            }
            // Ownership of the temporary file has moved to the orchestrator.
            stored = null;

            return new ProvisionOutcome(job.jobId(), username, password,
                    hostFor(dbType), portFor(dbType));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to process the uploaded backup", e);
        } finally {
            uploads.delete(stored);
        }
    }

    public void delete(DbType dbType, String databaseName, String username) {
        DatabaseNameValidator.requireValid(databaseName);
        if (jobs.hasRunningJobFor(dbType, databaseName)) {
            throw new RestoreInProgressException(databaseName);
        }

        DatabaseAdmin admin = providers.adminFor(dbType);
        if (!admin.exists(databaseName)) {
            throw new DatabaseNotFoundException(dbType, databaseName);
        }

        String resolved = (username == null || username.isBlank()) ? databaseName : username;
        DatabaseNameValidator.requireValid(resolved);
        admin.dropUser(databaseName, resolved);
        admin.drop(databaseName);
    }

    private static String resolveUsername(ProvisionCommand command) {
        if (!command.createUser()) {
            return null;
        }
        return (command.username() == null || command.username().isBlank())
                ? command.databaseName()
                : command.username();
    }

    private static void validateBackup(DbType dbType, Path file) throws IOException {
        if (!BackupInspector.isGzip(file)) {
            throw new InvalidBackupException(GZIP_REQUIRED_MESSAGE);
        }
        if (dbType == DbType.MARIADB && BackupInspector.containsDatabaseLevelStatements(file)) {
            throw new InvalidBackupException(DATABASE_LEVEL_STATEMENT_MESSAGE);
        }
    }

    private static void rollback(DatabaseAdmin admin, String databaseName, String username) {
        if (username != null) {
            admin.dropUser(databaseName, username);
        }
        admin.drop(databaseName);
    }

    private String hostFor(DbType dbType) {
        return dbType == DbType.MARIADB ? mariaDbProperties.host() : mongoDbProperties.host();
    }

    private int portFor(DbType dbType) {
        return dbType == DbType.MARIADB ? mariaDbProperties.port() : mongoDbProperties.port();
    }
}
```

- [ ] **Step 6: Run test to verify it passes**

Run: `mvn -q test -Dtest=DatabaseProvisioningServiceTest`
Expected: PASS — all twenty tests green.

- [ ] **Step 7: Write the failing query service test**

Create `src/test/java/com/example/dbmgr/core/DatabaseQueryServiceTest.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.core.exception.DatabaseNotFoundException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.JobStatus;
import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.ProviderRegistry;
import com.example.dbmgr.testsupport.FakeDatabaseAdmin;
import com.example.dbmgr.testsupport.FakeRestoreEngine;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatabaseQueryServiceTest {

    private FakeDatabaseAdmin admin;
    private JobRegistry jobs;
    private DatabaseQueryService service;

    @BeforeEach
    void setUp() {
        admin = new FakeDatabaseAdmin(DbType.MARIADB);
        ProviderRegistry providers = new ProviderRegistry(
                List.of(admin), List.of(new FakeRestoreEngine(DbType.MARIADB)));
        jobs = new JobRegistry(Clock.systemUTC());
        service = new DatabaseQueryService(providers, jobs);
    }

    @Test
    void describeReturnsLiveStatistics() {
        admin.setStats("orders", 4096, 3);

        DatabaseDescription description = service.describe(DbType.MARIADB, "orders");

        assertThat(description.exists()).isTrue();
        assertThat(description.stats().sizeBytes()).isEqualTo(4096);
        assertThat(description.stats().objectCount()).isEqualTo(3);
        assertThat(description.restore()).isNull();
    }

    @Test
    void describeAttachesTheLatestRestoreJob() {
        admin.setStats("orders", 4096, 3);
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 1000L);
        jobs.markRunning(job.jobId());

        DatabaseDescription description = service.describe(DbType.MARIADB, "orders");

        assertThat(description.restore()).isNotNull();
        assertThat(description.restore().jobId()).isEqualTo(job.jobId());
        assertThat(description.restore().status()).isEqualTo(JobStatus.RUNNING);
    }

    @Test
    void describeReportsNotFoundForAnAbsentDatabase() {
        assertThatThrownBy(() -> service.describe(DbType.MARIADB, "orders"))
                .isInstanceOf(DatabaseNotFoundException.class);
    }

    @Test
    void describeRejectsInvalidNames() {
        assertThatThrownBy(() -> service.describe(DbType.MARIADB, "my-db"))
                .isInstanceOf(com.example.dbmgr.core.exception.InvalidDatabaseNameException.class);
    }

    @Test
    void listReturnsEveryDatabaseWithItsStatistics() {
        admin.setStats("orders", 4096, 3);
        admin.setStats("items", 1024, 1);

        List<DatabaseDescription> all = service.list(DbType.MARIADB);

        assertThat(all).extracting(DatabaseDescription::databaseName)
                .containsExactlyInAnyOrder("orders", "items");
        assertThat(all).allMatch(DatabaseDescription::exists);
    }

    @Test
    void listAttachesRestoreJobsWhereTheyExist() {
        admin.setStats("orders", 4096, 3);
        admin.setStats("items", 1024, 1);
        RestoreJob job = jobs.create(DbType.MARIADB, "orders", 1000L);
        jobs.markRunning(job.jobId());
        jobs.markSucceeded(job.jobId());

        List<DatabaseDescription> all = service.list(DbType.MARIADB);

        assertThat(all).filteredOn(d -> d.databaseName().equals("orders"))
                .singleElement()
                .satisfies(d -> assertThat(d.restore().status()).isEqualTo(JobStatus.SUCCEEDED));
        assertThat(all).filteredOn(d -> d.databaseName().equals("items"))
                .singleElement()
                .satisfies(d -> assertThat(d.restore()).isNull());
    }

    @Test
    void listIsEmptyWhenThereAreNoDatabases() {
        assertThat(service.list(DbType.MARIADB)).isEmpty();
    }
}
```

- [ ] **Step 8: Run test to verify it fails**

Run: `mvn -q test -Dtest=DatabaseQueryServiceTest`
Expected: FAIL — compilation error, `DatabaseQueryService` and `DatabaseDescription` do not exist.

- [ ] **Step 9: Write DatabaseDescription and DatabaseQueryService**

Create `src/main/java/com/example/dbmgr/core/DatabaseDescription.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;

/**
 * @param stats   read live from the database on every request
 * @param restore the most recent restore job, or null when this service did not restore it
 *                or the record has aged out of the registry
 */
public record DatabaseDescription(
        DbType dbType,
        String databaseName,
        boolean exists,
        DatabaseStats stats,
        RestoreJob restore
) {
}
```

Create `src/main/java/com/example/dbmgr/core/DatabaseQueryService.java`:

```java
package com.example.dbmgr.core;

import com.example.dbmgr.core.exception.DatabaseNotFoundException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.provider.DatabaseAdmin;
import com.example.dbmgr.provider.DbType;
import com.example.dbmgr.provider.ProviderRegistry;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class DatabaseQueryService {

    private final ProviderRegistry providers;
    private final JobRegistry jobs;

    public DatabaseQueryService(ProviderRegistry providers, JobRegistry jobs) {
        this.providers = providers;
        this.jobs = jobs;
    }

    public DatabaseDescription describe(DbType dbType, String databaseName) {
        DatabaseNameValidator.requireValid(databaseName);
        DatabaseAdmin admin = providers.adminFor(dbType);
        if (!admin.exists(databaseName)) {
            throw new DatabaseNotFoundException(dbType, databaseName);
        }
        return describeExisting(dbType, admin, databaseName);
    }

    public List<DatabaseDescription> list(DbType dbType) {
        DatabaseAdmin admin = providers.adminFor(dbType);
        return admin.listDatabases().stream()
                .map(name -> describeExisting(dbType, admin, name))
                .toList();
    }

    private DatabaseDescription describeExisting(DbType dbType, DatabaseAdmin admin, String name) {
        return new DatabaseDescription(dbType, name, true, admin.inspect(name),
                jobs.findLatestFor(dbType, name).orElse(null));
    }
}
```

- [ ] **Step 10: Run tests to verify they pass**

Run: `mvn -q test -Dtest='DatabaseProvisioningServiceTest,DatabaseQueryServiceTest'`
Expected: PASS.

- [ ] **Step 11: Commit**

```bash
git add src/main/java/com/example/dbmgr/core src/test/java/com/example/dbmgr/core src/test/java/com/example/dbmgr/testsupport
git commit -m "feat: add database provisioning and query services"
```

---

## Task 17: REST layer

**Files:**
- Create: `src/main/java/com/example/dbmgr/api/dto/CreateDatabaseRequest.java`
- Create: `src/main/java/com/example/dbmgr/api/dto/CredentialsResponse.java`
- Create: `src/main/java/com/example/dbmgr/api/dto/CreateDatabaseResponse.java`
- Create: `src/main/java/com/example/dbmgr/api/dto/RestoreStatusResponse.java`
- Create: `src/main/java/com/example/dbmgr/api/dto/DatabaseDetailResponse.java`
- Create: `src/main/java/com/example/dbmgr/api/dto/DatabaseSummaryResponse.java`
- Create: `src/main/java/com/example/dbmgr/api/dto/DatabaseListResponse.java`
- Create: `src/main/java/com/example/dbmgr/api/DatabaseController.java`
- Create: `src/main/java/com/example/dbmgr/api/JobController.java`
- Create: `src/main/java/com/example/dbmgr/api/GlobalExceptionHandler.java`
- Test: `src/test/java/com/example/dbmgr/api/DatabaseControllerTest.java`
- Test: `src/test/java/com/example/dbmgr/api/JobControllerTest.java`

**Interfaces:**
- Consumes: `DatabaseProvisioningService`, `DatabaseQueryService` (Task 16), `JobRegistry` (Task 8), `DbType` (Task 4), every exception created so far
- Produces: the HTTP API described in spec section 4

Security filters are disabled in these slice tests — authentication is already covered end-to-end by `SecurityConfigTest` (Task 3), and mixing the two concerns here would obscure the status-code assertions.

- [ ] **Step 1: Write the failing controller test**

Create `src/test/java/com/example/dbmgr/api/DatabaseControllerTest.java`:

```java
package com.example.dbmgr.api;

import com.example.dbmgr.core.DatabaseDescription;
import com.example.dbmgr.core.DatabaseProvisioningService;
import com.example.dbmgr.core.DatabaseQueryService;
import com.example.dbmgr.core.ProvisionCommand;
import com.example.dbmgr.core.ProvisionOutcome;
import com.example.dbmgr.core.exception.DatabaseAlreadyExistsException;
import com.example.dbmgr.core.exception.DatabaseNotFoundException;
import com.example.dbmgr.core.exception.InvalidBackupException;
import com.example.dbmgr.core.exception.InvalidDatabaseNameException;
import com.example.dbmgr.core.exception.QueueFullException;
import com.example.dbmgr.core.exception.RestoreInProgressException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.JobStatus;
import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DatabaseStats;
import com.example.dbmgr.provider.DbType;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockMultipartFile;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.multipart;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(DatabaseController.class)
@AutoConfigureMockMvc(addFilters = false)
class DatabaseControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private DatabaseProvisioningService provisioning;

    @MockitoBean
    private DatabaseQueryService query;

    @MockitoBean
    private JobRegistry jobs;

    private MockMultipartFile jsonPart(String json) {
        return new MockMultipartFile("request", "", MediaType.APPLICATION_JSON_VALUE,
                json.getBytes(StandardCharsets.UTF_8));
    }

    private MockMultipartFile backupPart() {
        return new MockMultipartFile("backup", "dump.sql.gz",
                MediaType.APPLICATION_OCTET_STREAM_VALUE, new byte[] {0x1f, (byte) 0x8b, 0x08});
    }

    @Test
    void returns201WithCredentialsWhenNoBackupIsSupplied() throws Exception {
        given(provisioning.provision(eq(DbType.MARIADB), any(), isNull()))
                .willReturn(new ProvisionOutcome(null, "orders", "pw32", "mariadb.myns", 3306));

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.jobId").doesNotExist())
                .andExpect(jsonPath("$.dbType").value("mariadb"))
                .andExpect(jsonPath("$.databaseName").value("orders"))
                .andExpect(jsonPath("$.status").value("SUCCEEDED"))
                .andExpect(jsonPath("$.credentials.username").value("orders"))
                .andExpect(jsonPath("$.credentials.password").value("pw32"))
                .andExpect(jsonPath("$.credentials.host").value("mariadb.myns"))
                .andExpect(jsonPath("$.credentials.port").value(3306));
    }

    @Test
    void returns202WithStatusUrlWhenABackupIsSupplied() throws Exception {
        given(provisioning.provision(eq(DbType.MARIADB), any(), any()))
                .willReturn(new ProvisionOutcome("job-1", "orders", "pw32", "mariadb.myns", 3306));

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}"))
                        .file(backupPart()))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.jobId").value("job-1"))
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.statusUrl").value("/api/v1/jobs/job-1"));
    }

    @Test
    void omitsCredentialsWhenUserCreationWasDeclined() throws Exception {
        given(provisioning.provision(eq(DbType.MARIADB), any(), isNull()))
                .willReturn(new ProvisionOutcome(null, null, null, "mariadb.myns", 3306));

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\",\"createUser\":false}")))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.credentials").doesNotExist());
    }

    @Test
    void defaultsCreateUserToTrueWhenTheFieldIsAbsent() throws Exception {
        given(provisioning.provision(eq(DbType.MARIADB), any(), isNull()))
                .willReturn(new ProvisionOutcome(null, "orders", "pw32", "mariadb.myns", 3306));

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}")))
                .andExpect(status().isCreated());

        ArgumentCaptor<ProvisionCommand> captor = ArgumentCaptor.forClass(ProvisionCommand.class);
        verify(provisioning).provision(eq(DbType.MARIADB), captor.capture(), isNull());
        assertThat(captor.getValue().createUser()).isTrue();
        assertThat(captor.getValue().overwrite()).isFalse();
    }

    @Test
    void passesOverwriteAndUsernameThrough() throws Exception {
        given(provisioning.provision(eq(DbType.MARIADB), any(), isNull()))
                .willReturn(new ProvisionOutcome(null, "app_user", "pw32", "mariadb.myns", 3306));

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart(
                                "{\"databaseName\":\"orders\",\"overwrite\":true,\"username\":\"app_user\"}")))
                .andExpect(status().isCreated());

        ArgumentCaptor<ProvisionCommand> captor = ArgumentCaptor.forClass(ProvisionCommand.class);
        verify(provisioning).provision(eq(DbType.MARIADB), captor.capture(), isNull());
        assertThat(captor.getValue().overwrite()).isTrue();
        assertThat(captor.getValue().username()).isEqualTo("app_user");
    }

    @Test
    void returns404ForAnUnknownDbType() throws Exception {
        mockMvc.perform(multipart("/api/v1/postgres/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}")))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.detail").value(
                        org.hamcrest.Matchers.containsString("postgres")));
    }

    @Test
    void returnsDatabaseDetailWithLiveStatisticsAndRestoreState() throws Exception {
        RestoreJob job = new RestoreJob("job-1", DbType.MARIADB, "orders", JobStatus.RUNNING,
                300_000_000L, 50_000_000L, Instant.parse("2026-08-05T10:12:00Z"),
                Instant.parse("2026-08-05T10:12:03Z"), null, null);
        given(query.describe(DbType.MARIADB, "orders")).willReturn(
                new DatabaseDescription(DbType.MARIADB, "orders", true,
                        new DatabaseStats(10_485_760L, 12L), job));

        mockMvc.perform(get("/api/v1/mariadb/databases/orders"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dbType").value("mariadb"))
                .andExpect(jsonPath("$.databaseName").value("orders"))
                .andExpect(jsonPath("$.exists").value(true))
                .andExpect(jsonPath("$.sizeBytes").value(10_485_760L))
                .andExpect(jsonPath("$.objectCount").value(12))
                .andExpect(jsonPath("$.restore.jobId").value("job-1"))
                .andExpect(jsonPath("$.restore.status").value("RUNNING"))
                .andExpect(jsonPath("$.restore.progressPercent").value(16.7))
                .andExpect(jsonPath("$.restore.error").doesNotExist());
    }

    @Test
    void omitsRestoreBlockWhenNoJobIsKnown() throws Exception {
        given(query.describe(DbType.MARIADB, "orders")).willReturn(
                new DatabaseDescription(DbType.MARIADB, "orders", true,
                        new DatabaseStats(0L, 0L), null));

        mockMvc.perform(get("/api/v1/mariadb/databases/orders"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.restore").doesNotExist());
    }

    @Test
    void listsDatabasesInSummaryForm() throws Exception {
        RestoreJob job = new RestoreJob("job-1", DbType.MARIADB, "orders", JobStatus.SUCCEEDED,
                10L, 10L, Instant.now(), Instant.now(), Instant.now(), null);
        given(query.list(DbType.MARIADB)).willReturn(List.of(
                new DatabaseDescription(DbType.MARIADB, "orders", true,
                        new DatabaseStats(4096L, 3L), job),
                new DatabaseDescription(DbType.MARIADB, "items", true,
                        new DatabaseStats(1024L, 1L), null)));

        mockMvc.perform(get("/api/v1/mariadb/databases"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.dbType").value("mariadb"))
                .andExpect(jsonPath("$.databases.length()").value(2))
                .andExpect(jsonPath("$.databases[0].databaseName").value("orders"))
                .andExpect(jsonPath("$.databases[0].restoreStatus").value("SUCCEEDED"))
                .andExpect(jsonPath("$.databases[1].restoreStatus").doesNotExist());
    }

    @Test
    void deleteReturns204AndForwardsTheUsernameParameter() throws Exception {
        mockMvc.perform(delete("/api/v1/mariadb/databases/orders").param("username", "app_user"))
                .andExpect(status().isNoContent());

        verify(provisioning).delete(DbType.MARIADB, "orders", "app_user");
    }

    @Test
    void deleteWithoutUsernameForwardsNull() throws Exception {
        mockMvc.perform(delete("/api/v1/mariadb/databases/orders"))
                .andExpect(status().isNoContent());

        verify(provisioning).delete(DbType.MARIADB, "orders", null);
    }

    @Test
    void mapsInvalidDatabaseNameTo400() throws Exception {
        willThrow(new InvalidDatabaseNameException("my-db"))
                .given(provisioning).provision(any(), any(), any());

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"my-db\"}")))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value(400));
    }

    @Test
    void mapsInvalidBackupTo400() throws Exception {
        willThrow(new InvalidBackupException("Backup must be gzip-compressed."))
                .given(provisioning).provision(any(), any(), any());

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}"))
                        .file(backupPart()))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(
                        org.hamcrest.Matchers.containsString("gzip")));
    }

    @Test
    void mapsAlreadyExistsTo409() throws Exception {
        willThrow(new DatabaseAlreadyExistsException("orders"))
                .given(provisioning).provision(any(), any(), any());

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}")))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.detail").value(
                        org.hamcrest.Matchers.containsString("overwrite=true")));
    }

    @Test
    void mapsRestoreInProgressTo409() throws Exception {
        willThrow(new RestoreInProgressException("orders"))
                .given(provisioning).delete(any(), any(), any());

        mockMvc.perform(delete("/api/v1/mariadb/databases/orders"))
                .andExpect(status().isConflict());
    }

    @Test
    void mapsDatabaseNotFoundTo404() throws Exception {
        willThrow(new DatabaseNotFoundException(DbType.MARIADB, "orders"))
                .given(query).describe(any(), any());

        mockMvc.perform(get("/api/v1/mariadb/databases/orders"))
                .andExpect(status().isNotFound());
    }

    @Test
    void mapsQueueFullTo429() throws Exception {
        willThrow(new QueueFullException()).given(provisioning).provision(any(), any(), any());

        mockMvc.perform(multipart("/api/v1/mariadb/databases")
                        .file(jsonPart("{\"databaseName\":\"orders\"}")))
                .andExpect(status().isTooManyRequests());
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `mvn -q test -Dtest=DatabaseControllerTest`
Expected: FAIL — compilation error, `DatabaseController` and the DTOs do not exist.

- [ ] **Step 3: Write the request DTO**

Create `src/main/java/com/example/dbmgr/api/dto/CreateDatabaseRequest.java`:

```java
package com.example.dbmgr.api.dto;

import com.example.dbmgr.core.ProvisionCommand;
import jakarta.validation.constraints.NotBlank;

/**
 * createUser is a boxed Boolean so an absent field can be distinguished from an explicit
 * false — the API contract defaults it to true, which a primitive boolean could not express.
 */
public record CreateDatabaseRequest(
        @NotBlank String databaseName,
        boolean overwrite,
        Boolean createUser,
        String username
) {

    public CreateDatabaseRequest {
        if (createUser == null) {
            createUser = Boolean.TRUE;
        }
    }

    public ProvisionCommand toCommand() {
        return new ProvisionCommand(databaseName, overwrite, createUser, username);
    }
}
```

- [ ] **Step 4: Write the response DTOs**

Create `src/main/java/com/example/dbmgr/api/dto/CredentialsResponse.java`:

```java
package com.example.dbmgr.api.dto;

public record CredentialsResponse(String username, String password, String host, int port) {
}
```

Create `src/main/java/com/example/dbmgr/api/dto/CreateDatabaseResponse.java`:

```java
package com.example.dbmgr.api.dto;

import com.example.dbmgr.core.ProvisionOutcome;
import com.example.dbmgr.provider.DbType;

public record CreateDatabaseResponse(
        String jobId,
        String dbType,
        String databaseName,
        String status,
        CredentialsResponse credentials,
        String statusUrl
) {

    public static CreateDatabaseResponse from(DbType dbType, String databaseName,
                                              ProvisionOutcome outcome) {
        CredentialsResponse credentials = outcome.username() == null ? null
                : new CredentialsResponse(outcome.username(), outcome.password(),
                outcome.host(), outcome.port());
        boolean restoring = outcome.jobId() != null;
        return new CreateDatabaseResponse(
                outcome.jobId(),
                dbType.pathValue(),
                databaseName,
                restoring ? "PENDING" : "SUCCEEDED",
                credentials,
                restoring ? "/api/v1/jobs/" + outcome.jobId() : null);
    }
}
```

Create `src/main/java/com/example/dbmgr/api/dto/RestoreStatusResponse.java`:

```java
package com.example.dbmgr.api.dto;

import com.example.dbmgr.job.RestoreJob;

import java.time.Instant;

public record RestoreStatusResponse(
        String jobId,
        String status,
        Instant startedAt,
        Instant finishedAt,
        long totalBytes,
        long bytesSent,
        double progressPercent,
        String error
) {

    public static RestoreStatusResponse from(RestoreJob job) {
        if (job == null) {
            return null;
        }
        return new RestoreStatusResponse(
                job.jobId(), job.status().name(), job.startedAt(), job.finishedAt(),
                job.totalBytes(), job.bytesSent(), job.progressPercent(), job.error());
    }
}
```

Create `src/main/java/com/example/dbmgr/api/dto/DatabaseDetailResponse.java`:

```java
package com.example.dbmgr.api.dto;

import com.example.dbmgr.core.DatabaseDescription;

public record DatabaseDetailResponse(
        String dbType,
        String databaseName,
        boolean exists,
        long sizeBytes,
        long objectCount,
        RestoreStatusResponse restore
) {

    public static DatabaseDetailResponse from(DatabaseDescription description) {
        return new DatabaseDetailResponse(
                description.dbType().pathValue(),
                description.databaseName(),
                description.exists(),
                description.stats().sizeBytes(),
                description.stats().objectCount(),
                RestoreStatusResponse.from(description.restore()));
    }
}
```

Create `src/main/java/com/example/dbmgr/api/dto/DatabaseSummaryResponse.java`:

```java
package com.example.dbmgr.api.dto;

import com.example.dbmgr.core.DatabaseDescription;

public record DatabaseSummaryResponse(
        String databaseName,
        long sizeBytes,
        long objectCount,
        String restoreStatus
) {

    public static DatabaseSummaryResponse from(DatabaseDescription description) {
        return new DatabaseSummaryResponse(
                description.databaseName(),
                description.stats().sizeBytes(),
                description.stats().objectCount(),
                description.restore() == null ? null : description.restore().status().name());
    }
}
```

Create `src/main/java/com/example/dbmgr/api/dto/DatabaseListResponse.java`:

```java
package com.example.dbmgr.api.dto;

import java.util.List;

public record DatabaseListResponse(String dbType, List<DatabaseSummaryResponse> databases) {
}
```

- [ ] **Step 5: Configure null-field omission**

Add to `src/main/resources/application.yml` under the existing `spring:` block so `credentials`, `restore`, `statusUrl`, and `error` disappear rather than serialising as `null`:

```yaml
spring:
  jackson:
    default-property-inclusion: non_null
```

- [ ] **Step 6: Write the controllers**

Create `src/main/java/com/example/dbmgr/api/DatabaseController.java`:

```java
package com.example.dbmgr.api;

import com.example.dbmgr.api.dto.CreateDatabaseRequest;
import com.example.dbmgr.api.dto.CreateDatabaseResponse;
import com.example.dbmgr.api.dto.DatabaseDetailResponse;
import com.example.dbmgr.api.dto.DatabaseListResponse;
import com.example.dbmgr.api.dto.DatabaseSummaryResponse;
import com.example.dbmgr.core.DatabaseProvisioningService;
import com.example.dbmgr.core.DatabaseQueryService;
import com.example.dbmgr.core.ProvisionOutcome;
import com.example.dbmgr.provider.DbType;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

import java.util.List;

/**
 * A single controller serves both engines: the API contract makes dbType a path variable, so
 * separate MariaDB and MongoDB controllers would be identical but for one constant.
 */
@RestController
@RequestMapping("/api/v1/{dbType}/databases")
public class DatabaseController {

    private final DatabaseProvisioningService provisioning;
    private final DatabaseQueryService query;

    public DatabaseController(DatabaseProvisioningService provisioning, DatabaseQueryService query) {
        this.provisioning = provisioning;
        this.query = query;
    }

    @PostMapping(consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<CreateDatabaseResponse> create(
            @PathVariable String dbType,
            @RequestPart("request") @Valid CreateDatabaseRequest request,
            @RequestPart(value = "backup", required = false) MultipartFile backup) {

        DbType type = DbType.fromPath(dbType);
        ProvisionOutcome outcome = provisioning.provision(type, request.toCommand(), backup);
        CreateDatabaseResponse body =
                CreateDatabaseResponse.from(type, request.databaseName(), outcome);

        // 202 only when work continues after the response; a database with no backup is
        // fully created by the time the caller sees it.
        HttpStatus status = outcome.jobId() == null ? HttpStatus.CREATED : HttpStatus.ACCEPTED;
        return ResponseEntity.status(status).body(body);
    }

    @GetMapping
    public DatabaseListResponse list(@PathVariable String dbType) {
        DbType type = DbType.fromPath(dbType);
        List<DatabaseSummaryResponse> databases = query.list(type).stream()
                .map(DatabaseSummaryResponse::from)
                .toList();
        return new DatabaseListResponse(type.pathValue(), databases);
    }

    @GetMapping("/{databaseName}")
    public DatabaseDetailResponse describe(@PathVariable String dbType,
                                           @PathVariable String databaseName) {
        return DatabaseDetailResponse.from(
                query.describe(DbType.fromPath(dbType), databaseName));
    }

    @DeleteMapping("/{databaseName}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable String dbType,
                       @PathVariable String databaseName,
                       @RequestParam(required = false) String username) {
        provisioning.delete(DbType.fromPath(dbType), databaseName, username);
    }
}
```

Create `src/main/java/com/example/dbmgr/api/JobController.java`:

```java
package com.example.dbmgr.api;

import com.example.dbmgr.api.dto.RestoreStatusResponse;
import com.example.dbmgr.job.JobRegistry;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/jobs")
public class JobController {

    private final JobRegistry jobs;

    public JobController(JobRegistry jobs) {
        this.jobs = jobs;
    }

    @GetMapping("/{jobId}")
    public RestoreStatusResponse get(@PathVariable String jobId) {
        return RestoreStatusResponse.from(jobs.require(jobId));
    }
}
```

- [ ] **Step 7: Write the exception handler**

Create `src/main/java/com/example/dbmgr/api/GlobalExceptionHandler.java`:

```java
package com.example.dbmgr.api;

import com.example.dbmgr.core.exception.DatabaseAlreadyExistsException;
import com.example.dbmgr.core.exception.DatabaseNotFoundException;
import com.example.dbmgr.core.exception.InvalidBackupException;
import com.example.dbmgr.core.exception.InvalidDatabaseNameException;
import com.example.dbmgr.core.exception.JobNotFoundException;
import com.example.dbmgr.core.exception.QueueFullException;
import com.example.dbmgr.core.exception.RestoreInProgressException;
import com.example.dbmgr.core.exception.UnknownDbTypeException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.multipart.MaxUploadSizeExceededException;

import java.io.UncheckedIOException;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler({InvalidDatabaseNameException.class, InvalidBackupException.class})
    ProblemDetail onBadRequest(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

    @ExceptionHandler({UnknownDbTypeException.class, DatabaseNotFoundException.class,
            JobNotFoundException.class})
    ProblemDetail onNotFound(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler({DatabaseAlreadyExistsException.class, RestoreInProgressException.class})
    ProblemDetail onConflict(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler(QueueFullException.class)
    ProblemDetail onQueueFull(QueueFullException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.TOO_MANY_REQUESTS, e.getMessage());
    }

    @ExceptionHandler(MaxUploadSizeExceededException.class)
    ProblemDetail onUploadTooLarge(MaxUploadSizeExceededException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.PAYLOAD_TOO_LARGE,
                "The uploaded backup exceeds the configured maximum size.");
    }

    /** Never leak an internal message; the cause is logged with a stack trace instead. */
    @ExceptionHandler({UncheckedIOException.class, IllegalStateException.class})
    ProblemDetail onServerError(RuntimeException e) {
        log.error("Unhandled server error", e);
        return ProblemDetail.forStatusAndDetail(HttpStatus.INTERNAL_SERVER_ERROR,
                "The request could not be completed. See the service logs for details.");
    }
}
```

- [ ] **Step 8: Run test to verify it passes**

Run: `mvn -q test -Dtest=DatabaseControllerTest`
Expected: PASS — all seventeen tests green.

- [ ] **Step 9: Write and run the job controller test**

Create `src/test/java/com/example/dbmgr/api/JobControllerTest.java`:

```java
package com.example.dbmgr.api;

import com.example.dbmgr.core.exception.JobNotFoundException;
import com.example.dbmgr.job.JobRegistry;
import com.example.dbmgr.job.JobStatus;
import com.example.dbmgr.job.RestoreJob;
import com.example.dbmgr.provider.DbType;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.Instant;

import static org.mockito.BDDMockito.given;
import static org.mockito.BDDMockito.willThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(JobController.class)
@AutoConfigureMockMvc(addFilters = false)
class JobControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private JobRegistry jobs;

    @Test
    void returnsJobStatus() throws Exception {
        given(jobs.require("job-1")).willReturn(new RestoreJob(
                "job-1", DbType.MARIADB, "orders", JobStatus.FAILED,
                1000L, 400L, Instant.parse("2026-08-05T10:00:00Z"),
                Instant.parse("2026-08-05T10:00:01Z"), Instant.parse("2026-08-05T10:05:00Z"),
                "mariadb exited with code 1"));

        mockMvc.perform(get("/api/v1/jobs/job-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.jobId").value("job-1"))
                .andExpect(jsonPath("$.status").value("FAILED"))
                .andExpect(jsonPath("$.totalBytes").value(1000))
                .andExpect(jsonPath("$.bytesSent").value(400))
                .andExpect(jsonPath("$.progressPercent").value(40.0))
                .andExpect(jsonPath("$.error").value("mariadb exited with code 1"));
    }

    @Test
    void returns404ForAnUnknownJob() throws Exception {
        willThrow(new JobNotFoundException("nope")).given(jobs).require("nope");

        mockMvc.perform(get("/api/v1/jobs/nope"))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));
    }
}
```

Run: `mvn -q test -Dtest=JobControllerTest`
Expected: PASS.

- [ ] **Step 10: Run the whole suite**

Run: `mvn -q test`
Expected: PASS — every test so far, including the Testcontainers integration tests.

- [ ] **Step 11: Commit**

```bash
git add src/main/java/com/example/dbmgr/api src/main/resources/application.yml src/test/java/com/example/dbmgr/api
git commit -m "feat: add REST controllers, DTOs, and RFC 9457 error handling"
```

---

## Task 18: MariaDB end-to-end tests

**Files:**
- Test: `src/test/java/com/example/dbmgr/testsupport/ApiClient.java`
- Test: `src/test/java/com/example/dbmgr/MariaDbEndToEndTest.java`

**Interfaces:**
- Consumes: the entire application
- Produces: `ApiClient` helper reused by Task 19 — `createDatabase(...)`, `getJob(...)`, `getDatabase(...)`, `deleteDatabase(...)`, `awaitJobFinished(...)`

**Requires Docker and the `mariadb` client binary on PATH.**

- [ ] **Step 1: Write the API client helper**

Create `src/test/java/com/example/dbmgr/testsupport/ApiClient.java`:

```java
package com.example.dbmgr.testsupport;

import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.fail;

/** Thin HTTP wrapper so end-to-end tests read as API calls rather than plumbing. */
public class ApiClient {

    private final TestRestTemplate rest;

    public ApiClient(TestRestTemplate rest) {
        this.rest = rest.withBasicAuth("test-user", "test-password");
    }

    public ResponseEntity<Map> createDatabase(String dbType, String requestJson, byte[] backup) {
        MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();

        HttpHeaders jsonHeaders = new HttpHeaders();
        jsonHeaders.setContentType(MediaType.APPLICATION_JSON);
        body.add("request", new HttpEntity<>(requestJson, jsonHeaders));

        if (backup != null) {
            HttpHeaders fileHeaders = new HttpHeaders();
            fileHeaders.setContentType(MediaType.APPLICATION_OCTET_STREAM);
            ByteArrayResource resource = new ByteArrayResource(backup) {
                @Override
                public String getFilename() {
                    return "backup.gz";
                }
            };
            body.add("backup", new HttpEntity<>(resource, fileHeaders));
        }

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.MULTIPART_FORM_DATA);
        return rest.postForEntity("/api/v1/" + dbType + "/databases",
                new HttpEntity<>(body, headers), Map.class);
    }

    public ResponseEntity<Map> getDatabase(String dbType, String name) {
        return rest.getForEntity("/api/v1/" + dbType + "/databases/" + name, Map.class);
    }

    public ResponseEntity<Map> listDatabases(String dbType) {
        return rest.getForEntity("/api/v1/" + dbType + "/databases", Map.class);
    }

    public ResponseEntity<Map> getJob(String jobId) {
        return rest.getForEntity("/api/v1/jobs/" + jobId, Map.class);
    }

    public ResponseEntity<Void> deleteDatabase(String dbType, String name, String username) {
        String url = "/api/v1/" + dbType + "/databases/" + name
                + (username == null ? "" : "?username=" + username);
        return rest.exchange(url, HttpMethod.DELETE, null, Void.class);
    }

    /** Polls the job until it reaches a terminal state, then returns that state. */
    public String awaitJobFinished(String jobId, Duration timeout) throws InterruptedException {
        Instant deadline = Instant.now().plus(timeout);
        while (Instant.now().isBefore(deadline)) {
            Map body = getJob(jobId).getBody();
            String status = body == null ? null : (String) body.get("status");
            if ("SUCCEEDED".equals(status) || "FAILED".equals(status)) {
                return status;
            }
            Thread.sleep(200);
        }
        return fail("Restore job %s did not finish within %s", jobId, timeout);
    }
}
```

- [ ] **Step 2: Write the failing end-to-end test**

Create `src/test/java/com/example/dbmgr/MariaDbEndToEndTest.java`:

```java
package com.example.dbmgr;

import com.example.dbmgr.testsupport.ApiClient;
import com.example.dbmgr.testsupport.BackupFixtures;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@EnabledIf("com.example.dbmgr.testsupport.CliAvailability#mariadbAvailable")
class MariaDbEndToEndTest {

    private static final String ROOT_PASSWORD = "root-secret";
    private static final Duration RESTORE_TIMEOUT = Duration.ofMinutes(2);

    private static final String VALID_SQL = """
            CREATE TABLE `orders` (`id` INT NOT NULL PRIMARY KEY, `label` VARCHAR(32));
            INSERT INTO `orders` VALUES (1, 'one'), (2, 'two');
            CREATE TABLE `items` (`id` INT NOT NULL PRIMARY KEY);
            """;

    @Container
    static MariaDBContainer<?> mariadb = new MariaDBContainer<>("mariadb:11.4")
            .withEnv("MARIADB_ROOT_PASSWORD", ROOT_PASSWORD);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) throws IOException {
        registry.add("dbmgr.mariadb.host", mariadb::getHost);
        registry.add("dbmgr.mariadb.port", () -> mariadb.getMappedPort(3306));
        registry.add("dbmgr.mariadb.admin-username", () -> "root");
        registry.add("dbmgr.mariadb.admin-password", () -> ROOT_PASSWORD);

        Path uploads = Files.createTempDirectory("dbmgr-e2e-mariadb");
        registry.add("dbmgr.restore.work-dir", uploads::toString);
        registry.add("spring.servlet.multipart.location", uploads::toString);
    }

    @Autowired
    private TestRestTemplate rest;

    private ApiClient api;

    @BeforeEach
    void setUp() {
        api = new ApiClient(rest);
    }

    private String uniqueName() {
        return "db_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> credentialsOf(ResponseEntity<Map> response) {
        return (Map<String, Object>) response.getBody().get("credentials");
    }

    @Test
    void createsDatabaseAndReturnsWorkingCredentials() {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mariadb", "{\"databaseName\":\"" + name + "\"}", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody().get("jobId")).isNull();

        Map<String, Object> credentials = credentialsOf(response);
        assertThat(credentials.get("username")).isEqualTo(name);

        try (HikariDataSource asUser = new HikariDataSource()) {
            asUser.setJdbcUrl("jdbc:mariadb://" + mariadb.getHost()
                    + ":" + mariadb.getMappedPort(3306) + "/" + name);
            asUser.setUsername((String) credentials.get("username"));
            asUser.setPassword((String) credentials.get("password"));
            new JdbcTemplate(asUser).execute("CREATE TABLE `probe` (id INT PRIMARY KEY)");
        }

        api.deleteDatabase("mariadb", name, null);
    }

    @Test
    void restoresAGzippedDumpAsynchronously() throws Exception {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mariadb", "{\"databaseName\":\"" + name + "\"}",
                BackupFixtures.gzipBytes(VALID_SQL));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        String jobId = (String) response.getBody().get("jobId");
        assertThat(jobId).isNotNull();
        assertThat(response.getBody().get("statusUrl")).isEqualTo("/api/v1/jobs/" + jobId);

        assertThat(api.awaitJobFinished(jobId, RESTORE_TIMEOUT)).isEqualTo("SUCCEEDED");

        Map body = api.getDatabase("mariadb", name).getBody();
        assertThat(body.get("exists")).isEqualTo(true);
        assertThat(((Number) body.get("objectCount")).intValue()).isEqualTo(2);
        assertThat(((Map) body.get("restore")).get("status")).isEqualTo("SUCCEEDED");

        api.deleteDatabase("mariadb", name, null);
    }

    @Test
    void rejectsDumpContainingDatabaseLevelStatements() throws Exception {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mariadb", "{\"databaseName\":\"" + name + "\"}",
                BackupFixtures.gzipBytes("USE `legacy`;\n" + VALID_SQL));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(api.getDatabase("mariadb", name).getStatusCode())
                .as("the target database must not have been created")
                .isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(api.listDatabases("mariadb").getBody().toString())
                .as("the archive's database must not have been created either")
                .doesNotContain("legacy");
    }

    @Test
    void rejectsUncompressedDump() {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mariadb", "{\"databaseName\":\"" + name + "\"}",
                VALID_SQL.getBytes(StandardCharsets.UTF_8));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().get("detail").toString()).contains("gzip");
        assertThat(api.getDatabase("mariadb", name).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void rejectsDuplicateNameUnlessOverwriteIsRequested() throws Exception {
        String name = uniqueName();
        api.createDatabase("mariadb", "{\"databaseName\":\"" + name + "\"}", null);

        ResponseEntity<Map> conflict = api.createDatabase(
                "mariadb", "{\"databaseName\":\"" + name + "\"}", null);
        assertThat(conflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        ResponseEntity<Map> overwritten = api.createDatabase("mariadb",
                "{\"databaseName\":\"" + name + "\",\"overwrite\":true}",
                BackupFixtures.gzipBytes(VALID_SQL));
        assertThat(overwritten.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        assertThat(api.awaitJobFinished((String) overwritten.getBody().get("jobId"), RESTORE_TIMEOUT))
                .isEqualTo("SUCCEEDED");

        api.deleteDatabase("mariadb", name, null);
    }

    @Test
    void deleteRemovesDatabaseAndDefaultUser() {
        String name = uniqueName();
        api.createDatabase("mariadb", "{\"databaseName\":\"" + name + "\"}", null);

        assertThat(api.deleteDatabase("mariadb", name, null).getStatusCode())
                .isEqualTo(HttpStatus.NO_CONTENT);

        assertThat(api.getDatabase("mariadb", name).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(adminJdbc().queryForObject(
                "SELECT COUNT(*) FROM mysql.user WHERE User = ?", Integer.class, name)).isZero();
    }

    /** Spec section 4.3: a custom username must be supplied again at delete time. */
    @Test
    void deleteLeavesACustomUserBehindUnlessNamed() {
        String name = uniqueName();
        String user = "u_" + name;
        api.createDatabase("mariadb",
                "{\"databaseName\":\"" + name + "\",\"username\":\"" + user + "\"}", null);

        api.deleteDatabase("mariadb", name, null);
        assertThat(adminJdbc().queryForObject(
                "SELECT COUNT(*) FROM mysql.user WHERE User = ?", Integer.class, user)).isEqualTo(1);

        api.createDatabase("mariadb",
                "{\"databaseName\":\"" + name + "\",\"username\":\"" + user + "\"}", null);
        api.deleteDatabase("mariadb", name, user);
        assertThat(adminJdbc().queryForObject(
                "SELECT COUNT(*) FROM mysql.user WHERE User = ?", Integer.class, user)).isZero();
    }

    @Test
    void createUserFalseCreatesNoAccount() {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase("mariadb",
                "{\"databaseName\":\"" + name + "\",\"createUser\":false}", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody().get("credentials")).isNull();
        assertThat(adminJdbc().queryForObject(
                "SELECT COUNT(*) FROM mysql.user WHERE User = ?", Integer.class, name)).isZero();

        api.deleteDatabase("mariadb", name, null);
    }

    /** Spec section 6.4: a failed restore leaves the database in place for diagnosis. */
    @Test
    void failedRestoreKeepsTheDatabaseAndRecordsStderr() throws Exception {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mariadb", "{\"databaseName\":\"" + name + "\"}",
                BackupFixtures.gzipBytes("CREATE TABLE `orders` (this is not valid sql);\n"));

        String jobId = (String) response.getBody().get("jobId");
        assertThat(api.awaitJobFinished(jobId, RESTORE_TIMEOUT)).isEqualTo("FAILED");

        Map job = api.getJob(jobId).getBody();
        assertThat((String) job.get("error")).contains("mariadb exited with code");

        assertThat(api.getDatabase("mariadb", name).getStatusCode())
                .as("a failed restore must not drop the database")
                .isEqualTo(HttpStatus.OK);

        api.deleteDatabase("mariadb", name, null);
    }

    @Test
    void listExcludesSystemSchemas() {
        String name = uniqueName();
        api.createDatabase("mariadb", "{\"databaseName\":\"" + name + "\"}", null);

        String rendered = api.listDatabases("mariadb").getBody().toString();

        assertThat(rendered).contains(name);
        assertThat(rendered).doesNotContain("information_schema", "performance_schema");

        api.deleteDatabase("mariadb", name, null);
    }

    private JdbcTemplate adminJdbc() {
        HikariDataSource admin = new HikariDataSource();
        admin.setJdbcUrl("jdbc:mariadb://" + mariadb.getHost()
                + ":" + mariadb.getMappedPort(3306) + "/");
        admin.setUsername("root");
        admin.setPassword(ROOT_PASSWORD);
        admin.setMaximumPoolSize(1);
        return new JdbcTemplate(admin);
    }

    @Test
    void unknownJobIdReturns404() {
        assertThat(api.getJob("does-not-exist").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void unknownDbTypeReturns404() {
        assertThat(api.listDatabases("postgres").getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }
}
```

- [ ] **Step 3: Run test to verify it fails, then passes**

Run: `mvn -q test -Dtest=MariaDbEndToEndTest`

The first run fails on the missing `ApiClient` import until Step 1 is in place; after that, all twelve tests must pass with no production-code changes. If any fail, fix the production code — these assertions encode the spec, not the implementation.

- [ ] **Step 4: Commit**

```bash
git add src/test/java/com/example/dbmgr/MariaDbEndToEndTest.java src/test/java/com/example/dbmgr/testsupport/ApiClient.java
git commit -m "test: add MariaDB end-to-end coverage for create, restore, and delete"
```

---

## Task 19: MongoDB end-to-end tests

**Files:**
- Test: `src/test/java/com/example/dbmgr/MongoDbEndToEndTest.java`

**Interfaces:**
- Consumes: the entire application, `ApiClient` (Task 18), `CliAvailability` (Task 13)
- Produces: nothing consumed by later tasks

**Requires Docker plus `mongorestore` and `mongodump` on PATH.**

- [ ] **Step 1: Write the failing test**

Create `src/test/java/com/example/dbmgr/MongoDbEndToEndTest.java`:

```java
package com.example.dbmgr;

import com.example.dbmgr.process.CommandResult;
import com.example.dbmgr.process.CommandRunner;
import com.example.dbmgr.testsupport.ApiClient;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIf;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.MongoDBContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
@EnabledIf("com.example.dbmgr.testsupport.CliAvailability#mongorestoreAvailable")
@EnabledIf("com.example.dbmgr.testsupport.CliAvailability#mongodumpAvailable")
class MongoDbEndToEndTest {

    private static final Duration RESTORE_TIMEOUT = Duration.ofMinutes(2);

    @Container
    static MongoDBContainer mongo = new MongoDBContainer("mongo:8.0");

    static MongoClient client;
    static Path scratch;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) throws IOException {
        registry.add("dbmgr.mongodb.host", mongo::getHost);
        registry.add("dbmgr.mongodb.port", () -> mongo.getMappedPort(27017));
        // The test container runs without authentication, so no credentials are configured.
        registry.add("dbmgr.mongodb.admin-username", () -> "");
        registry.add("dbmgr.mongodb.admin-password", () -> "");

        Path uploads = Files.createTempDirectory("dbmgr-e2e-mongo");
        registry.add("dbmgr.restore.work-dir", uploads::toString);
        registry.add("spring.servlet.multipart.location", uploads::toString);
    }

    @BeforeAll
    static void openClient() throws IOException {
        client = MongoClients.create(mongo.getConnectionString());
        scratch = Files.createTempDirectory("dbmgr-e2e-mongo-dumps");
    }

    @AfterAll
    static void closeClient() {
        client.close();
    }

    @Autowired
    private TestRestTemplate rest;

    private ApiClient api;

    @BeforeEach
    void setUp() {
        api = new ApiClient(rest);
    }

    private String uniqueName() {
        return "db_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    }

    /** Seeds a database, dumps it to a gzipped archive, drops the source, returns the bytes. */
    private byte[] dumpAndDrop(String databaseName, int collections) throws Exception {
        for (int i = 0; i < collections; i++) {
            client.getDatabase(databaseName).getCollection("c" + i)
                    .insertOne(new Document("value", i));
        }
        Path archive = scratch.resolve(databaseName + ".archive.gz");
        List<String> command = new ArrayList<>(List.of(
                "mongodump",
                "--host=" + mongo.getHost(),
                "--port=" + mongo.getMappedPort(27017),
                "--db=" + databaseName,
                "--archive=" + archive,
                "--gzip"));
        CommandResult result = new CommandRunner().run(command, null, Duration.ofMinutes(2));
        assertThat(result.isSuccess()).as("mongodump stderr: %s", result.stderrTail()).isTrue();
        client.getDatabase(databaseName).drop();
        return Files.readAllBytes(archive);
    }

    @Test
    void createsDatabaseWithUserAndReportsItAsExisting() {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mongodb", "{\"databaseName\":\"" + name + "\"}", null);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(((Map) response.getBody().get("credentials")).get("username")).isEqualTo(name);

        // Spec section 12.3: an empty MongoDB database is visible only because it has a user.
        Map body = api.getDatabase("mongodb", name).getBody();
        assertThat(body.get("exists")).isEqualTo(true);
        assertThat(((Number) body.get("objectCount")).intValue()).isZero();

        api.deleteDatabase("mongodb", name, null);
        assertThat(api.getDatabase("mongodb", name).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void restoresAnArchiveWhoseNameMatchesTheTarget() throws Exception {
        String name = uniqueName();
        byte[] archive = dumpAndDrop(name, 3);

        ResponseEntity<Map> response = api.createDatabase(
                "mongodb", "{\"databaseName\":\"" + name + "\"}", archive);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        String jobId = (String) response.getBody().get("jobId");
        assertThat(api.awaitJobFinished(jobId, RESTORE_TIMEOUT)).isEqualTo("SUCCEEDED");

        Map body = api.getDatabase("mongodb", name).getBody();
        assertThat(((Number) body.get("objectCount")).intValue()).isEqualTo(3);

        api.deleteDatabase("mongodb", name, null);
    }

    /**
     * Spec sections 5.3 and 5.4 together: --nsInclude stops the archive's own database from
     * being recreated, and the post-restore check turns the silent empty result into FAILED.
     */
    @Test
    void archiveWithADifferentNameFailsAndCreatesNoStrayDatabase() throws Exception {
        String archivedName = uniqueName();
        String targetName = uniqueName();
        byte[] archive = dumpAndDrop(archivedName, 3);

        ResponseEntity<Map> response = api.createDatabase(
                "mongodb", "{\"databaseName\":\"" + targetName + "\"}", archive);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);
        String jobId = (String) response.getBody().get("jobId");
        assertThat(api.awaitJobFinished(jobId, RESTORE_TIMEOUT)).isEqualTo("FAILED");

        Map job = api.getJob(jobId).getBody();
        assertThat((String) job.get("error"))
                .contains(targetName)
                .contains("different database name");

        assertThat(api.listDatabases("mongodb").getBody().toString())
                .as("the archive's original database must not be resurrected")
                .doesNotContain(archivedName);

        api.deleteDatabase("mongodb", targetName, null);
    }

    @Test
    void rejectsUncompressedArchive() {
        String name = uniqueName();

        ResponseEntity<Map> response = api.createDatabase(
                "mongodb", "{\"databaseName\":\"" + name + "\"}",
                "not an archive".getBytes(StandardCharsets.UTF_8));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().get("detail").toString()).contains("gzip");
        assertThat(api.getDatabase("mongodb", name).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void listExcludesSystemDatabases() {
        String name = uniqueName();
        api.createDatabase("mongodb", "{\"databaseName\":\"" + name + "\"}", null);

        String rendered = api.listDatabases("mongodb").getBody().toString();

        assertThat(rendered).doesNotContain("\"admin\"", "\"config\"", "\"local\"");

        api.deleteDatabase("mongodb", name, null);
    }
}
```

- [ ] **Step 2: Run test to verify it passes**

Run: `mvn -q test -Dtest=MongoDbEndToEndTest`
Expected: PASS — all five tests green with no production-code changes.

- [ ] **Step 3: Run the whole suite**

Run: `mvn -q test`
Expected: PASS — every unit, slice, integration, and end-to-end test.

- [ ] **Step 4: Commit**

```bash
git add src/test/java/com/example/dbmgr/MongoDbEndToEndTest.java
git commit -m "test: add MongoDB end-to-end coverage including name-mismatch failure"
```

---

## Task 20: Container image, Kubernetes manifests, and API document

**Files:**
- Create: `Dockerfile`
- Create: `.dockerignore`
- Create: `deploy/secret.example.yaml`
- Create: `deploy/deployment.yaml`
- Create: `deploy/service.yaml`
- Create: `src/main/resources/static/openapi.yaml`
- Create: `README.md`

**Interfaces:**
- Consumes: the built application
- Produces: a runnable image carrying both CLI binaries, and manifests encoding the deployment constraints from spec section 10.2

- [ ] **Step 1: Write the .dockerignore**

Create `.dockerignore`:

```
target/
.git/
.idea/
docs/
deploy/
*.md
```

- [ ] **Step 2: Write the Dockerfile**

Create `Dockerfile`:

```dockerfile
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline
COPY src ./src
RUN mvn -B -q package -DskipTests

FROM eclipse-temurin:21-jre-noble

# mariadb-client comes from the Ubuntu archive; mongodb-database-tools needs MongoDB's own
# repository, which is why the key and source list are added here.
RUN set -eux; \
    apt-get update; \
    apt-get install -y --no-install-recommends ca-certificates curl gnupg mariadb-client; \
    curl -fsSL https://pgp.mongodb.com/server-8.0.asc \
        | gpg --dearmor -o /usr/share/keyrings/mongodb.gpg; \
    echo "deb [signed-by=/usr/share/keyrings/mongodb.gpg] https://repo.mongodb.org/apt/ubuntu noble/mongodb-org/8.0 multiverse" \
        > /etc/apt/sources.list.d/mongodb-org-8.0.list; \
    apt-get update; \
    apt-get install -y --no-install-recommends mongodb-database-tools; \
    apt-get purge -y --auto-remove gnupg curl; \
    rm -rf /var/lib/apt/lists/*

RUN useradd --system --uid 10001 --create-home dbmgr \
    && mkdir -p /work/uploads \
    && chown -R 10001:10001 /work

COPY --from=build /build/target/dbmgr-0.1.0-SNAPSHOT.jar /app/app.jar

USER 10001
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
```

- [ ] **Step 3: Verify the image actually carries both binaries**

Run:

```bash
docker build -t dbmgr:dev .
```

Then:

```bash
docker run --rm --entrypoint sh dbmgr:dev -c "mariadb --version && mongorestore --version && id"
```

Expected: a MariaDB client version line, a mongorestore version line, and `uid=10001`. If either binary is missing the restore engines will fail at runtime with "No such file or directory" — fix the Dockerfile before continuing.

- [ ] **Step 4: Write the Secret template**

Create `deploy/secret.example.yaml`:

```yaml
# Copy to secret.yaml, fill in real values, and apply. Do not commit the filled-in copy.
#
# Generate the API password hash with:
#   htpasswd -bnBC 10 "" 'your-password' | tr -d ':\n'
# then prefix the result with {bcrypt}
apiVersion: v1
kind: Secret
metadata:
  name: dbmgr-secrets
type: Opaque
stringData:
  MARIADB_ADMIN_PASSWORD: "change-me"
  MONGO_ADMIN_PASSWORD: "change-me"
  API_USERNAME: "dbmgr"
  API_PASSWORD_BCRYPT: "{bcrypt}$2a$10$replace-with-a-real-hash"
```

- [ ] **Step 5: Write the Deployment**

Create `deploy/deployment.yaml`:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: dbmgr
  labels:
    app: dbmgr
spec:
  # Restore job state lives in memory (spec section 12.2). A second replica would answer
  # status queries for jobs it has never seen. Do not raise this.
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: dbmgr
  template:
    metadata:
      labels:
        app: dbmgr
    spec:
      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
      containers:
        - name: dbmgr
          image: dbmgr:dev
          imagePullPolicy: IfNotPresent
          ports:
            - name: http
              containerPort: 8080
          env:
            - name: DBMGR_MARIADB_HOST
              value: mariadb
            - name: DBMGR_MONGODB_HOST
              value: mongodb
          envFrom:
            - secretRef:
                name: dbmgr-secrets
          volumeMounts:
            - name: work
              mountPath: /work
          resources:
            requests:
              cpu: 100m
              memory: 512Mi
              ephemeral-storage: 1Gi
            limits:
              cpu: "1"
              memory: 1Gi
              # Must cover the emptyDir sizeLimit below plus the JVM's own scratch usage.
              ephemeral-storage: 3Gi
          livenessProbe:
            httpGet:
              path: /actuator/health/liveness
              port: http
            initialDelaySeconds: 20
            periodSeconds: 15
          readinessProbe:
            httpGet:
              path: /actuator/health/readiness
              port: http
            initialDelaySeconds: 10
            periodSeconds: 10
      volumes:
        - name: work
          emptyDir:
            # NEVER add `medium: Memory` here. That makes this a tmpfs, so a 500 MB upload
            # becomes 500 MB of RAM counted against the memory limit and the pod is
            # OOMKilled. Spec section 10.2.
            sizeLimit: 2Gi
```

- [ ] **Step 6: Write the Service**

Create `deploy/service.yaml`:

```yaml
apiVersion: v1
kind: Service
metadata:
  name: dbmgr
  labels:
    app: dbmgr
spec:
  # ClusterIP only. This API can drop databases; it must not be exposed outside the cluster.
  type: ClusterIP
  selector:
    app: dbmgr
  ports:
    - name: http
      port: 8080
      targetPort: http
```

- [ ] **Step 7: Validate the manifests**

Run:

```bash
kubectl apply --dry-run=client -f deploy/deployment.yaml -f deploy/service.yaml -f deploy/secret.example.yaml
```

Expected: three `... (dry run)` confirmations and no errors.

- [ ] **Step 8: Write the OpenAPI document**

Create `src/main/resources/static/openapi.yaml`:

```yaml
openapi: 3.1.0
info:
  title: K8s Database Manager
  version: 0.1.0
  description: >
    Creates, deletes, and reports on databases in a MariaDB and a MongoDB instance running in
    the same Kubernetes namespace. Backups must be gzip-compressed. Restores run
    asynchronously; poll the job or the database resource for completion.
servers:
  - url: /
security:
  - basicAuth: []
paths:
  /api/v1/{dbType}/databases:
    parameters:
      - $ref: '#/components/parameters/DbType'
    get:
      summary: List databases
      responses:
        '200':
          description: All non-system databases
          content:
            application/json:
              schema: { $ref: '#/components/schemas/DatabaseList' }
        '404': { $ref: '#/components/responses/Problem' }
    post:
      summary: Create a database, optionally restoring a backup
      requestBody:
        required: true
        content:
          multipart/form-data:
            schema:
              type: object
              required: [request]
              properties:
                request: { $ref: '#/components/schemas/CreateDatabaseRequest' }
                backup:
                  type: string
                  format: binary
                  description: Gzip-compressed backup. Omit to create an empty database.
      responses:
        '201':
          description: Database created; no restore was requested
          content:
            application/json:
              schema: { $ref: '#/components/schemas/CreateDatabaseResponse' }
        '202':
          description: Database created; restore accepted and running in the background
          content:
            application/json:
              schema: { $ref: '#/components/schemas/CreateDatabaseResponse' }
        '400': { $ref: '#/components/responses/Problem' }
        '409': { $ref: '#/components/responses/Problem' }
        '413': { $ref: '#/components/responses/Problem' }
        '429': { $ref: '#/components/responses/Problem' }
  /api/v1/{dbType}/databases/{databaseName}:
    parameters:
      - $ref: '#/components/parameters/DbType'
      - name: databaseName
        in: path
        required: true
        schema: { type: string, pattern: '^[a-zA-Z][a-zA-Z0-9_]{0,63}$' }
    get:
      summary: Describe a database and its latest restore
      responses:
        '200':
          description: Live statistics plus restore state
          content:
            application/json:
              schema: { $ref: '#/components/schemas/DatabaseDetail' }
        '404': { $ref: '#/components/responses/Problem' }
    delete:
      summary: Drop the database and its provisioned user
      parameters:
        - name: username
          in: query
          required: false
          schema: { type: string }
          description: >
            Required only when the database was created with a custom username. Without it,
            the user matching the database name is dropped and a custom user is left behind.
      responses:
        '204': { description: Deleted }
        '404': { $ref: '#/components/responses/Problem' }
        '409': { $ref: '#/components/responses/Problem' }
  /api/v1/jobs/{jobId}:
    get:
      summary: Get restore job status
      parameters:
        - name: jobId
          in: path
          required: true
          schema: { type: string }
      responses:
        '200':
          description: Job state
          content:
            application/json:
              schema: { $ref: '#/components/schemas/RestoreStatus' }
        '404': { $ref: '#/components/responses/Problem' }
components:
  securitySchemes:
    basicAuth:
      type: http
      scheme: basic
  parameters:
    DbType:
      name: dbType
      in: path
      required: true
      schema: { type: string, enum: [mariadb, mongodb] }
  responses:
    Problem:
      description: RFC 9457 problem detail
      content:
        application/problem+json:
          schema: { $ref: '#/components/schemas/ProblemDetail' }
  schemas:
    CreateDatabaseRequest:
      type: object
      required: [databaseName]
      properties:
        databaseName: { type: string, pattern: '^[a-zA-Z][a-zA-Z0-9_]{0,63}$' }
        overwrite:
          type: boolean
          default: false
          description: Drop an existing database of the same name before creating it.
        createUser: { type: boolean, default: true }
        username:
          type: string
          description: Defaults to databaseName. Remember it — DELETE needs it back.
    Credentials:
      type: object
      description: Returned exactly once, on creation. The service does not store the password.
      properties:
        username: { type: string }
        password: { type: string }
        host: { type: string }
        port: { type: integer }
    CreateDatabaseResponse:
      type: object
      properties:
        jobId: { type: [string, 'null'] }
        dbType: { type: string }
        databaseName: { type: string }
        status: { type: string, enum: [PENDING, SUCCEEDED] }
        credentials: { $ref: '#/components/schemas/Credentials' }
        statusUrl: { type: [string, 'null'] }
    RestoreStatus:
      type: object
      properties:
        jobId: { type: string }
        status: { type: string, enum: [PENDING, RUNNING, SUCCEEDED, FAILED] }
        startedAt: { type: [string, 'null'], format: date-time }
        finishedAt: { type: [string, 'null'], format: date-time }
        totalBytes: { type: integer, format: int64 }
        bytesSent: { type: integer, format: int64 }
        progressPercent:
          type: number
          description: >
            Share of the backup file handed to the restore binary, NOT the share applied.
            It reaches 100 while the process is still finishing. Judge completion by status.
        error: { type: [string, 'null'] }
    DatabaseDetail:
      type: object
      properties:
        dbType: { type: string }
        databaseName: { type: string }
        exists: { type: boolean }
        sizeBytes: { type: integer, format: int64 }
        objectCount:
          type: integer
          format: int64
          description: Table count for MariaDB, collection count for MongoDB.
        restore: { $ref: '#/components/schemas/RestoreStatus' }
    DatabaseSummary:
      type: object
      properties:
        databaseName: { type: string }
        sizeBytes: { type: integer, format: int64 }
        objectCount: { type: integer, format: int64 }
        restoreStatus: { type: [string, 'null'] }
    DatabaseList:
      type: object
      properties:
        dbType: { type: string }
        databases:
          type: array
          items: { $ref: '#/components/schemas/DatabaseSummary' }
    ProblemDetail:
      type: object
      properties:
        type: { type: string }
        title: { type: string }
        status: { type: integer }
        detail: { type: string }
        instance: { type: string }
```

- [ ] **Step 9: Write the README**

Create `README.md`:

```markdown
# K8s Database Manager

REST API for managing MariaDB and MongoDB databases inside a single Kubernetes namespace:
create (optionally restoring a gzipped backup), delete, and query status.

Design: [docs/superpowers/specs/2026-08-05-k8s-db-manager-design.md](docs/superpowers/specs/2026-08-05-k8s-db-manager-design.md)
API: `src/main/resources/static/openapi.yaml`, served at `/openapi.yaml`.

## Requirements

- Java 21, Maven
- Docker (integration tests use Testcontainers)
- `mariadb`, `mongorestore`, and `mongodump` on PATH for the restore integration tests.
  Tests needing a missing binary are skipped with a warning; CI runs them in the project image.

## Build and test

    mvn test
    docker build -t dbmgr:dev .

## Deploy

    kubectl apply -f deploy/secret.yaml -f deploy/deployment.yaml -f deploy/service.yaml

## Backups must be gzipped

    mysqldump orders | gzip > orders.sql.gz
    mongodump --db orders --archive --gzip > orders.archive.gz

Do not use `mysqldump --databases` — the resulting `USE` statement would override the target
database name, so the API rejects such dumps with 400.

## Operational notes

- `replicas: 1` is required; restore job state is in memory and does not survive a restart.
  After a restart, a database whose `restore` field is `null` but which was expected to have
  been restored should be treated as untrustworthy and redone.
- Never set `medium: Memory` on the work `emptyDir` — uploads would consume RAM.
- Credentials are returned once, at creation. Store them immediately.
- A custom `username` must be passed back to `DELETE` or the account is left behind.
```

- [ ] **Step 10: Final verification**

Run: `mvn -q test`
Expected: PASS, with no skipped tests when the three CLI binaries are present.

- [ ] **Step 11: Commit**

```bash
git add Dockerfile .dockerignore deploy src/main/resources/static/openapi.yaml README.md
git commit -m "chore: add container image, Kubernetes manifests, and API documentation"
```

---

## Self-Review

Ran after the plan was complete, checking it back against the spec.

### Spec coverage

| Spec section | Requirement | Task |
|---|---|---|
| §1 | Create / delete / status for MariaDB and MongoDB | 16, 17 |
| §2 | Java 21, Spring Boot 4.1.0, Maven, minimal dependency set | 1 |
| §3.2 | `DatabaseAdmin` / `RestoreEngine` abstraction | 10 |
| §3.3 | Streaming path, counter before decompression | 5, 13, 14 |
| §3.4 | `CommandRunner`, `CountingInputStream`, `UploadStore`, `BackupInspector`, `JobRegistry` | 5–9 |
| §4.1 | POST contract, 201 vs 202, credentials once | 17 |
| §4.2 | GET detail with live stats plus restore block | 16, 17 |
| §4.3 | DELETE with optional `username` | 16, 17 |
| §4.4 | RFC 9457 problem details, full status-code table | 17 |
| §4.5 | Name whitelist and its three justifications | 4 |
| §5.1 | CLI invocations, `--defaults-extra-file`, `--nsInclude` | 13, 14 |
| §5.2 | Mandatory gzip by magic bytes; MariaDB SQL pre-scan | 6, 16 |
| §5.3 | MongoDB name mismatch handled without a new field | 14, 19 |
| §5.4 | Post-restore emptiness verification | 15 |
| §6.2 | Sync/async boundary in the documented order | 16 |
| §6.3 | concurrency 1, queue 10 → 429, 30 min timeout, 24 h retention | 8, 15 |
| §6.4 | Failed restore keeps the database | 13, 15, 18 |
| §7 | Basic Auth, bcrypt, alphanumeric passwords, scoped grants, masking | 3, 4, 7, 11, 12 |
| §8 | Full configuration surface | 1, 2 |
| §9 | All ten integration scenarios | 11–14, 18, 19 |
| §10 | Dockerfile with both binaries, manifests with the emptyDir warning | 20 |
| §12.3 | MongoDB `exists` includes "has a user" | 12, 19 |
| §12.6 | Custom username must be supplied at delete time | 16, 18 |

No spec requirement is left without a task.

### Issues found and fixed inline while reviewing

1. **`Clock` bean had no home.** `JobRegistry` and `JobCleanupTask` both need one, but the first task to need it was Task 8, which otherwise had no configuration file. Resolved by creating `ExecutorConfig` early in Task 8 with just `clock()`, then extending it in Task 15 — the file is created once and grown, never duplicated.
2. **Original "services" task was too large.** Provisioning, querying, and orchestration in one task would have been a single reviewer gate over roughly 400 lines across three responsibilities. Split into Task 15 (orchestrator) and Task 16 (services), each with its own test cycle. Later task numbers shifted accordingly.
3. **`spring.jackson.default-property-inclusion`.** Without it, `credentials`, `restore`, `statusUrl`, and `error` would serialise as explicit `null`, contradicting the `doesNotExist()` assertions in Task 17. Added as an explicit step rather than left as an assumed default.

### Type consistency

Checked every cross-task reference. `DatabaseStats(sizeBytes, objectCount)`, `CommandResult(exitCode, stderrTail, timedOut)`, `RestoreJob`'s ten components, `ProvisionOutcome(jobId, username, password, host, port)`, and the `JobRegistry` method names are used identically everywhere they appear. `RestoreEngine.restore` takes `LongConsumer` in the interface, both implementations, both fakes, and the orchestrator.

### Known deviations from the spec's file list

Both are documented in the File Structure section above with reasoning: a single `DatabaseController` rather than one per engine, and an added `DatabaseQueryService`.

---

## Execution

Plan complete and saved to `docs/superpowers/plans/2026-08-05-k8s-db-manager.md`.

