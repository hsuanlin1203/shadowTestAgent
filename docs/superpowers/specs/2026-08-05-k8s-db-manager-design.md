# K8s 同 namespace 資料庫管理服務 — 設計文件

- **日期**：2026-08-05
- **狀態**：待審核
- **技術棧**：Java 21、Spring Boot 4.1.0、Maven

---

## 1. 目的與範圍

提供一組 RESTful API，管理部署在同一個 Kubernetes namespace 內的 **MariaDB** 與 **MongoDB** 實例上的資料庫。

### 核心功能

1. **建立 database** —— 選配上傳備份檔還原資料，同時建立專用帳號並授權
2. **刪除 database** —— 連同專用帳號一併移除
3. **查詢建立狀況** —— 非同步還原的即時進度與最終結果，以及資料庫的實際現況

### 明確排除（Out of Scope）

| 排除項目 | 理由 |
|---|---|
| 佈建 MariaDB / MongoDB 實例本身（StatefulSet、PVC、Service） | 本服務是資料庫客戶端，不呼叫 K8s API，不需要 ServiceAccount RBAC |
| 多實例管理 | 各一個固定實例，啟動時由設定決定 |
| 備份匯出（dump） | 只做還原方向 |
| Job 持久化、跨重啟續存 | 記憶體 job 表，見 §12 已知限制 |
| 取消進行中的 job | 逾時機制已涵蓋失控情境 |
| 排程備份、資料庫監控 | 不屬於本服務職責 |

---

## 2. 技術選型

| 項目 | 選擇 | 說明 |
|---|---|---|
| JDK | Java 21 | Spring Boot 4.x 基線為 Java 17，21 在支援範圍內 |
| 框架 | Spring Boot 4.1.0 | 2026-06-10 GA，支援至 2027-07-31 |
| 建置 | Maven | — |
| MariaDB 存取 | `spring-boot-starter-jdbc` + `mariadb-java-client` | 只做 DDL 與 `information_schema` 查詢，不需要 JPA |
| MongoDB 存取 | `mongodb-driver-sync` | 只做 `createUser` / `dropDatabase` / `listCollections` / `dbStats`，不需要 Spring Data 的 repository 與物件映射 |
| 還原引擎 | `mariadb` CLI、`mongorestore` CLI | 見 §5.1 |
| 認證 | `spring-boot-starter-security`（Basic Auth） | — |
| 測試 | JUnit 5、AssertJ、Mockito、Testcontainers | — |

**不引入 springdoc-openapi**：springdoc 對 Spring 大版本更新歷來落後數月，Spring Boot 4.1 / Spring Framework 7 的相容性有風險。API 文件改為手寫 `src/main/resources/static/openapi.yaml`，零相依風險。

**DataSource 明確建立**：以 `@Configuration` 從 `dbmgr.mariadb.*` 建立 `DataSource`，**不使用 `spring.datasource` 自動組態**。本服務連線的對象是「MariaDB 伺服器」而非某個特定 database，套用一般應用的資料來源慣例只會造成語意混淆。

---

## 3. 架構

### 3.1 分層

```
api/          REST Controller、DTO、GlobalExceptionHandler
  ↓
core/         DatabaseProvisioningService、RestoreOrchestrator、
              DatabaseNameValidator、CredentialGenerator、BackupInspector
  ↓
provider/     DatabaseAdmin（介面）、RestoreEngine（介面）、ProviderRegistry
  ├─ mariadb/  MariaDbAdmin、MariaDbRestoreEngine
  └─ mongodb/  MongoDbAdmin、MongoRestoreEngine
  ↓
process/      CommandRunner、CommandResult、CountingInputStream
job/          RestoreJob、JobStatus、JobRegistry、JobCleanupTask
upload/       UploadStore
config/       SecurityConfig、各 Properties、DataSourceConfig、
              MongoClientConfig、ExecutorConfig
```

### 3.2 核心抽象

兩種資料庫的差異全部收斂到兩個介面，上層業務邏輯只實作一次。

**`DatabaseAdmin`** —— 資料庫層級的管理操作

| 方法 | MariaDB 實作 | MongoDB 實作 |
|---|---|---|
| `exists(name)` | 查 `information_schema.SCHEMATA` | `listDatabaseNames()` **或**該 db 有本服務建立的 user（見 §12.3） |
| `create(name)` | `` CREATE DATABASE `name` `` | 無操作（MongoDB 無 DDL，資料寫入時自動建立） |
| `drop(name)` | `` DROP DATABASE `name` `` | `db.dropDatabase()` |
| `createUser(name, pwd)` | `CREATE USER` + `GRANT` | `db.createUser()` role `dbOwner` |
| `dropUser(name)` | `DROP USER` | `db.dropUser()` |
| `inspect(name)` | `information_schema.TABLES` 取 table 數與 `SUM(DATA_LENGTH+INDEX_LENGTH)` | `dbStats()` 取 `collections` 與 `dataSize` |
| `listDatabases()` | 排除 `mysql`、`information_schema`、`performance_schema`、`sys` | 排除 `admin`、`local`、`config` |

**`RestoreEngine`** —— 把備份串流餵進資料庫

```java
RestoreResult restore(String databaseName, Path backupFile, ProgressListener listener);
```

`ProviderRegistry` 依路徑參數 `dbType` 取出對應的 `(DatabaseAdmin, RestoreEngine)` 組合。新增第三種資料庫只需新增一組實作，上層零改動。

### 3.3 統一的資料流

`mariadb` CLI 讀 stdin；`mongorestore --archive`（不帶檔名）**同樣讀 stdin**。兩種還原因此共用完全相同的資料流形狀與進度機制，沒有分岔邏輯：

```
HTTP multipart
  → Tomcat 直接寫磁碟（file-size-threshold=0）
  → transferTo() 同檔案系統 rename
  → emptyDir/uploads/<jobId>.dump
  → FileInputStream
  → CountingInputStream        ← 進度來源
  → [MariaDB: GZIPInputStream] ← MongoDB 不解壓，交給 mongorestore --gzip
  → 子行程 stdin
```

**Heap 峰值等於 I/O 緩衝區大小（數十 KB），與檔案大小無關。**

### 3.4 共用元件

- **`CommandRunner`** —— 包裝 `ProcessBuilder`：逾時強制終止、stderr 收集（保留尾端 4 KB）、exit code 判讀、log 輸出時遮蔽密碼
- **`CountingInputStream`** —— 計算已送出的位元組數，驅動進度回報
- **`UploadStore`** —— multipart 落地與清理
- **`BackupInspector`** —— 純函式、無 IO 副作用：gzip magic bytes 驗證、SQL 前導語句掃描
- **`JobRegistry`** —— `ConcurrentHashMap` + 單執行緒 executor

### 3.5 被否決的替代方案

| 方案 | 否決理由 |
|---|---|
| `@Async` + `CompletableFuture` 當 job 模型 | 拿不到中途進度，也無法列出目前有哪些 job，撐不起「即時查看建立狀況」的需求。顯式 `JobRegistry` 多約 80 行程式碼，換到可查詢的狀態 |
| JDBC 自行拆解 SQL 語句執行 | 需自行處理 `DELIMITER`、stored procedure、trigger、`/*!40101 */` 條件註解，是公認的易錯區。CLI 由資料庫官方維護，行為正確 |
| 動態佈建 K8s 資源 | 需求確認為在既有實例上操作，引入 K8s Client 與 RBAC 是不必要的複雜度 |

---

## 4. API 契約

**Base path**：`/api/v1/{dbType}/databases`，`dbType` ∈ `mariadb` | `mongodb`（不合法回 `404`）

| Method | Path | 用途 | 成功回應 |
|---|---|---|---|
| `POST` | `/api/v1/{dbType}/databases` | 建立 db + user，選配還原 | `201` / `202` |
| `GET` | `/api/v1/{dbType}/databases` | 列出所有 db | `200` |
| `GET` | `/api/v1/{dbType}/databases/{name}` | 單一 db 現況 + 還原狀態 | `200` |
| `DELETE` | `/api/v1/{dbType}/databases/{name}` | 刪除 db + user | `204` |
| `GET` | `/api/v1/jobs/{jobId}` | 還原 job 狀態 | `200` |

### 4.1 建立 database

`POST /api/v1/{dbType}/databases`，`Content-Type: multipart/form-data`

| Part | 型別 | 必填 | 說明 |
|---|---|---|---|
| `request` | `application/json` | 是 | 見下 |
| `backup` | `application/octet-stream` | 否 | **必須為 gzip 壓縮**。MariaDB 放 `mysqldump \| gzip` 的產出；MongoDB 放 `mongodump --archive --gzip` 的產出 |

```json
{
  "databaseName": "orders",
  "overwrite": false,
  "createUser": true,
  "username": null
}
```

- `username` 省略時預設等於 `databaseName`
- `overwrite` 預設 `false`
- `createUser` 預設 `true`。設為 `false` 時不建立帳號，回應的 `credentials` 為 `null`

**回應**：有 `backup` → `202 Accepted`；無 `backup` → `201 Created`（`jobId` 為 `null`）。兩者 body 形狀相同：

```json
{
  "jobId": "01J8XKQ2M4R7YV3B5N8P6T9WZC",
  "dbType": "mariadb",
  "databaseName": "orders",
  "status": "PENDING",
  "credentials": {
    "username": "orders",
    "password": "aB3xK9mQ7pR2sT5vW8yZ1cD4fG6hJ0nL",
    "host": "mariadb.myns.svc.cluster.local",
    "port": 3306
  },
  "statusUrl": "/api/v1/jobs/01J8XKQ2M4R7YV3B5N8P6T9WZC"
}
```

> **`credentials` 只在這一次回應出現。** 服務不保存明文密碼、不寫入 log，後續任何 GET 都不會再回傳。呼叫端有責任立即保存 —— 遺失即失去該帳號的存取權，需刪除 database 重建。

### 4.2 查詢 database 現況

`GET /api/v1/{dbType}/databases/{name}`

```json
{
  "dbType": "mariadb",
  "databaseName": "orders",
  "exists": true,
  "sizeBytes": 10485760,
  "objectCount": 12,
  "restore": {
    "jobId": "01J8XKQ2M4R7YV3B5N8P6T9WZC",
    "status": "RUNNING",
    "startedAt": "2026-08-05T10:12:03Z",
    "finishedAt": null,
    "totalBytes": 314572800,
    "bytesSent": 52428800,
    "progressPercent": 16.7,
    "error": null
  }
}
```

- `sizeBytes` / `objectCount`：**每次請求即時查詢**真實資料庫，還原進行中會持續增長
- `restore`：來自記憶體 job 表。該 database 非本服務還原、或 job 記錄已過期時為 `null`

> **`progressPercent` 的精確定義**：已送入 CLI stdin 的位元組佔備份檔實體大小的比例。**不等於**資料已套用完成 —— 收尾階段會停在 100% 等待 CLI 建立索引、執行最後的語句。**判斷完成一律以 `status` 為準。**

`GET /api/v1/{dbType}/databases`（列表）回傳精簡版：每項含 `databaseName`、`sizeBytes`、`objectCount`、`restoreStatus`，不含 `restore` 明細。系統資料庫一律排除。

### 4.3 刪除 database

`DELETE /api/v1/{dbType}/databases/{name}?username=<optional>` → `204 No Content`

執行 `DROP DATABASE`，並刪除對應的專用帳號。

**帳號名稱的解析規則**：服務不持久化「哪個帳號屬於哪個 database」的對應關係（job 表在記憶體、且僅保留 24 小時）。因此：

- 未帶 `username` 參數時，刪除**與 database 同名**的帳號 —— 涵蓋建立時未指定 `username` 的預設情況
- 建立時指定過自訂 `username` 者，刪除時**必須帶上 `?username=<name>`**，否則該帳號會被遺留
- 目標帳號不存在時視為正常（冪等），不影響 `DROP DATABASE` 的結果

呼叫端有責任記住自訂的帳號名稱。此設計是「不引入持久化儲存」的直接代價，見 §12.6。

**該 database 存在 `RUNNING` 中的 job 時回 `409`** —— 不允許移除正在寫入的資料庫。

### 4.4 錯誤格式

統一使用 RFC 9457 `ProblemDetail`（Spring Boot 內建）：

```json
{
  "type": "about:blank",
  "title": "Conflict",
  "status": 409,
  "detail": "Database 'orders' already exists. Pass overwrite=true to replace it.",
  "instance": "/api/v1/mariadb/databases"
}
```

| 狀態碼 | 情境 |
|---|---|
| `400` | 名稱不合規、`request` JSON 格式錯誤、備份檔非 gzip、SQL 含 database 層級語句 |
| `401` | Basic Auth 失敗 |
| `404` | database 不存在、`jobId` 不存在、`dbType` 不合法 |
| `409` | database 已存在且未帶 `overwrite=true`；刪除時有還原進行中 |
| `413` | 上傳超過 `max-file-size` |
| `429` | 還原等待佇列已滿 |
| `500` / `502` | 底層資料庫連線或 CLI 執行失敗 |

### 4.5 名稱驗證

```
^[a-zA-Z][a-zA-Z0-9_]{0,63}$
```

字母開頭，僅允許英數與底線，長度上限 64。驗證失敗直接回 `400`，不建立任何連線。

這條規則同時解決三個問題：

1. **SQL injection** —— database 名稱無法用 JDBC 參數綁定（只能字串拼接），白名單是唯一可靠的防線
2. **CLI argument injection** —— 名稱會作為參數傳給 `mariadb` / `mongorestore`。強制字母開頭，可封死 `--host=evil` 這類被 CLI 當成旗標解析的攻擊路徑
3. **跨資料庫相容** —— 同時滿足 MongoDB 的限制（禁 `/\. "$*<>:|?`、63 bytes 上限）與 MariaDB 的識別字規則

即便如此，所有 MariaDB DDL 仍一律以反引號包裹識別字（`` `orders` ``）作為縱深防禦 —— 成本為零，且日後放寬規則時不會留下漏洞。

---

## 5. 還原流程

### 5.1 執行方式

**MariaDB**

```
mariadb --defaults-extra-file=<臨時 cnf> \
        --host=<host> --port=<port> \
        --database=<name> \
        --batch --silent --binary-mode
```

- 備份內容由 Java 解壓後餵入 stdin
- 密碼寫入權限 `600` 的臨時 `.cnf`（`[client]` 區段），用完立即刪除 —— 不走命令列參數，`ps` 無法窺見
- 不使用 `--force`，遇錯即停

**MongoDB**

```
mongorestore --uri="mongodb://<user>:<pwd>@<host>:<port>/?authSource=admin" \
             --archive --gzip \
             --nsInclude='<name>.*'
```

- 備份原始位元組直接餵入 stdin，不由 Java 解壓
- `--nsInclude` 的作用見 §5.3

### 5.2 備份檔驗證（`BackupInspector`）

**兩種資料庫共通：強制 gzip。** 檢查檔頭前 2 bytes 是否為 `1f 8b`，否則回 `400`：

> `Backup must be gzip-compressed. MariaDB: mysqldump <db> | gzip > backup.sql.gz. MongoDB: mongodump --db <db> --archive --gzip > backup.archive.gz`

**驗證依據為 magic bytes 而非副檔名** —— 副檔名可任意命名，magic bytes 不會誤導。

強制壓縮同時帶來實質效益：幾百 MB 的 dump 壓縮後傳輸時間大幅縮短，緩解 §12.1 描述的上傳阻塞問題；且 `BackupInspector` 退化為單一規則，兩種資料庫共用同一條驗證路徑，消除偵測分支與對應的測試組合。

**MariaDB 專屬：SQL 前導語句掃描。**

`mysqldump` 有兩種產出形態：

| dump 指令 | 檔案內容 | 餵入 `mariadb --database=orders` 的結果 |
|---|---|---|
| `mysqldump mydb` | 僅 `CREATE TABLE` / `INSERT` | 正確寫入 `orders` |
| `mysqldump --databases mydb` | 額外含 `CREATE DATABASE` + `USE` | **無視 `--database` 參數，資料寫入 `mydb`** |

第二種會導致 API 回報「`orders` 建立成功」，但資料實際灌入 `mydb`，而 `orders` 為空。`--all-databases` 更危險 —— 含 `mysql` 系統庫，可能覆寫權限表。

**處理方式**：檔案落地後、送入 CLI 前，解壓開頭 64 KB，以 regex 比對行首的 `USE ` 或 `CREATE DATABASE`（忽略 `--` 註解行，不分大小寫）。命中即回 `400`：

> `Backup contains database-level statements (USE / CREATE DATABASE) which would override the target database name. Re-dump without --databases: mysqldump <db> | gzip > backup.sql.gz`

**選擇拒絕而非自動改寫**：串流改寫需要行級解析，而 `USE ` 這類字串可能出現在資料內容中，誤判的代價是靜默損壞資料。明確拒絕優於聰明猜測。掃描範圍 64 KB 足夠 —— `mysqldump` 的 database 層級語句必定出現在每個 database 區塊開頭。

### 5.3 MongoDB 名稱不符的處理

mongodump archive 內嵌原始 database 名稱，藏在二進位 gzip 標頭中。自行解析 archive 格式成本過高，因此**不要求呼叫端提供原始名稱**。

風險在於 `mongorestore` 的預設行為是「照 archive 內記載的名稱還原」。若 archive 內是 `legacy` 而目標是 `orders`，預設會在同一實例建出一個塞滿資料的 `legacy`，而 `orders` 為空。

**解法：`--nsInclude='<name>.*'`。** 這是過濾器而非改名器 —— 名稱相符則正常還原；不符則一筆都不寫入，不產生任何多餘的 database，目標維持空的，交由 §5.4 的驗證捕捉。

### 5.4 還原後驗證（兩種資料庫共通）

`mongorestore` 在 namespace 完全不匹配時會**正常結束、exit code 0、什麼都沒還原**。單看 exit code 會誤判為成功。

因此每次還原結束後，即使 exit code 為 0，仍執行一次驗證：查詢目標 database 的 table / collection 數量。**若「已處理位元組數 > 0 但物件數為 0」，強制標記為 `FAILED`：**

> `Restore produced no collections in 'orders'. The backup archive likely contains a different database name. Re-dump with the matching name, or use mongorestore --nsFrom/--nsTo manually.`

這道驗證不只涵蓋名稱不符，任何「CLI 回報成功但實際未寫入」的靜默失敗都會被捕捉。

---

## 6. Job 生命週期

### 6.1 狀態機

```
PENDING ──▶ RUNNING ──┬──▶ SUCCEEDED
                      └──▶ FAILED
```

### 6.2 同步 / 非同步邊界

**同步階段**（HTTP 請求執行緒內，回應前完成）：

1. Basic Auth 驗證
2. 接收 multipart body，檔案落地 emptyDir
3. 驗證 database 名稱格式
4. 驗證備份檔（gzip、SQL 前導語句）
5. 檢查名稱是否已存在 → 衝突且無 `overwrite=true` 回 `409`
6. `overwrite=true` 時先 `DROP DATABASE` + `DROP USER`
7. `CREATE DATABASE`
8. `CREATE USER` + 授權，產生隨機密碼
9. 註冊 job（`PENDING`），提交 executor
10. 回傳 `202` / `201`，含帳密

**非同步階段**（背景執行緒）：

11. job → `RUNNING`
12. 串流餵入 CLI stdin，持續更新 `bytesSent`
13. 執行 §5.4 還原後驗證
14. job → `SUCCEEDED` / `FAILED`
15. `finally` 刪除暫存檔

**設計意圖**：`202` 回傳的瞬間 database 已存在、帳號已可連線，只是內容仍在灌入。建立與授權是毫秒級 DDL，沒有非同步的必要；真正耗時的只有步驟 12。

### 6.3 併發與資源保護

| 項目 | 設定 | 說明 |
|---|---|---|
| 併發數 | `concurrency: 1` | 單執行緒 executor，避免多個大還原同時衝擊資料庫 |
| 等待佇列 | `queueCapacity: 10` | 超過回 `429` |
| 逾時 | `timeout: 30m` | 超時 `destroyForcibly()` 終止子行程，job → `FAILED` |
| 保留期 | `jobRetention: 24h` | `@Scheduled` 每 10 分鐘清理終結逾期的 job |

另維護 `(dbType, databaseName) → 最新 jobId` 索引，供 `GET /{name}` 查詢使用。

### 6.4 還原失敗的處置

**失敗時保留半殘的 database，不自動 `DROP`。** job 標記 `FAILED`，並附上 CLI stderr 尾端（上限 4 KB，密碼已遮蔽）。

理由有二：

1. 自動 `DROP` 會湮滅診斷證據，事後無從追查失敗原因
2. `overwrite=true` 情境下舊資料已被刪除，若新還原失敗又自動 `DROP`，等同一次操作損失兩份資料

代價是失敗後 namespace 內會累積無用的 database，需人工清理。操作者可自行選擇 `DELETE` 或重新上傳。

---

## 7. 安全

### 7.1 認證與授權

- **Basic Auth**，`spring-boot-starter-security`
- 帳號密碼由 K8s Secret 注入環境變數，**密碼以 bcrypt hash 形式提供**（`{bcrypt}$2a$...`，透過 `DelegatingPasswordEncoder`），服務不持有明文
- `SessionCreationPolicy.STATELESS`，關閉 CSRF（無狀態 API）
- `/actuator/health/**` 放行供 K8s probe 使用；`/api/**` 全部要求認證

### 7.2 產生的密碼

`SecureRandom` 產生 32 字元，字元集限定 `[A-Za-z0-9]`。**刻意排除符號** —— 避免在 MongoDB 連線 URI 中需要 percent-encoding，以及在 shell / 設定檔中的跳脫問題。

### 7.3 授權範圍

- **MariaDB**：`` GRANT ALL PRIVILEGES ON `name`.* TO 'name'@'%' ``，**不給 `GRANT OPTION`**
- **MongoDB**：`dbOwner` role，範圍限定該 database

### 7.4 密碼不落痕跡

| 位置 | 處理 |
|---|---|
| `mariadb` CLI | 權限 `600` 的臨時 `.cnf` + `--defaults-extra-file`，`ps` 無法窺見，用完刪除 |
| `mongorestore` | **只能經 `--uri` 傳遞，會出現在 Pod 行程列表**。單租戶 Pod 內無其他使用者，判定為可接受風險 |
| 應用 log | `CommandRunner` 記錄指令時將密碼欄位替換為 `***` |
| Job 錯誤訊息 | stderr 內容經同一套遮蔽規則處理後才存入 |

---

## 8. 設定

```yaml
spring:
  servlet:
    multipart:
      file-size-threshold: 0B      # 一律直接寫磁碟，不在記憶體累積
      location: /work/uploads      # 指向 emptyDir，使 transferTo() 成為 rename
      max-file-size: 1GB
      max-request-size: 1GB

dbmgr:
  mariadb:
    host: mariadb.myns.svc.cluster.local
    port: 3306
    adminUsername: root
    adminPassword: ${MARIADB_ADMIN_PASSWORD}
  mongodb:
    host: mongodb.myns.svc.cluster.local
    port: 27017
    adminUsername: root
    adminPassword: ${MONGO_ADMIN_PASSWORD}
    authDatabase: admin
  restore:
    workDir: /work/uploads
    timeout: 30m
    concurrency: 1
    queueCapacity: 10
    jobRetention: 24h
  auth:
    username: ${API_USERNAME}
    passwordHash: ${API_PASSWORD_BCRYPT}
```

`multipart.location` 與 `restore.workDir` 指向**同一個檔案系統**，使 `transferTo()` 成為單次 rename 系統呼叫，不複製資料。磁碟僅佔用 1 份檔案大小；若指向不同檔案系統，會退化為串流複製並短暫佔用 2 份。

---

## 9. 測試策略

整合測試是本專案的主戰場 —— 所有風險都集中在「與真實資料庫、真實 CLI 的互動」上，mock 掉等同未測試。

| 層級 | 工具 | 涵蓋範圍 |
|---|---|---|
| 單元 | JUnit 5 + AssertJ + Mockito | `DatabaseNameValidator`、`JobRegistry` 併發正確性、`CommandRunner`（以假 shell script 造出各種 exit code / 逾時 / 大量 stderr）、`BackupInspector`（gzip 偵測、SQL 前導掃描，餵入各形態 dump 樣本） |
| Web | `@WebMvcTest` + MockMvc | Basic Auth、狀態碼、`ProblemDetail` 格式、multipart 綁定 |
| 整合 | **Testcontainers**（MariaDB + MongoDB） | 見下方情境清單 |

### 整合測試必要情境

每一條對應設計中的一個具體決策：

1. 建立 db + user → **以回傳的帳密實際連線**，並驗證其無法存取其他 database
2. 還原小型 dump → `objectCount` 正確、`status` 為 `SUCCEEDED`
3. 上傳 `mysqldump --databases` 產出 → 回 `400`，且**目標 db 未被寫入任何內容**
4. 上傳未壓縮檔案（兩種 dbType 各測一次）→ 回 `400`，且**目標 db 未被寫入任何內容**
5. MongoDB archive 名稱不符 → job `FAILED`，且**實例上未多出任何 database**（驗證 `--nsInclude` 確實阻擋）
6. `overwrite=true` 的刪除重建流程
7. `DELETE` 未帶 `username` → database 與同名 user 皆消失
8. `DELETE` 帶 `?username=<自訂名>` → 自訂帳號被刪除；不帶則帳號遺留（驗證 §4.3 的解析規則）
9. `createUser: false` → 回應 `credentials` 為 `null`，且實例上未新增任何帳號
10. 還原失敗 → database 被保留、job `FAILED` 且 `error` 含 stderr 內容

### CLI binary 的測試依賴

整合測試在 JVM 側執行，需要 `mariadb` 與 `mongorestore` 存在於 PATH。

- **本機**：JUnit `@EnabledIf` 偵測 binary，缺少則跳過並印出明確警告，開發者不會被卡住
- **CI**：直接使用正式 `Dockerfile` 的同一個 base image 執行測試，確保這些測試在 CI 必定執行，而非被靜默跳過

---

## 10. 容器與部署

### 10.1 Dockerfile

多階段建置：

| 階段 | Base image | 內容 |
|---|---|---|
| build | `maven:3.9-eclipse-temurin-21` | `mvn package` |
| runtime | `eclipse-temurin:21-jre-noble` | JAR + `mariadb-client` + `mongodb-database-tools` |

`mongodb-database-tools` 不在 Ubuntu 預設 repo，需加入 MongoDB 官方 apt repo 或直接下載 `.deb` 安裝。容器以非 root 使用者執行。

### 10.2 Deployment 要點

```yaml
replicas: 1                        # 記憶體 job 表的前提，不可調高（見 §12.2）

volumes:
  - name: work
    emptyDir:
      sizeLimit: 2Gi               # 必須使用預設 medium（節點磁碟）

resources:
  limits:
    ephemeral-storage: 3Gi         # 需涵蓋 emptyDir 用量
```

> **`emptyDir` 絕對不可設定 `medium: Memory`。**
>
> 該設定會使 emptyDir 成為 tmpfs（記憶體檔案系統），500 MB 的上傳檔案就是實打實的 500 MB RAM，並計入 Pod 的 memory limit，直接觸發 OOMKilled。應用層的串流設計再乾淨也無法補救。

節點磁碟需能承受「上限檔案大小 × 併發數」。併發預設為 1，因此為 1 份。

Probe 使用 `/actuator/health/liveness` 與 `/actuator/health/readiness`。

---

## 11. 專案結構

```
src/main/java/com/example/dbmgr/
  DbManagerApplication.java
  config/     SecurityConfig, MariaDbProperties, MongoDbProperties,
              RestoreProperties, DataSourceConfig, MongoClientConfig, ExecutorConfig
  api/        MariaDbController, MongoDbController, JobController,
              GlobalExceptionHandler, dto/
  core/       DatabaseProvisioningService, RestoreOrchestrator,
              DatabaseNameValidator, CredentialGenerator, BackupInspector
  job/        RestoreJob, JobStatus, JobRegistry, JobCleanupTask
  provider/   DbType, DatabaseAdmin, RestoreEngine, ProviderRegistry
    mariadb/  MariaDbAdmin, MariaDbRestoreEngine
    mongodb/  MongoDbAdmin, MongoRestoreEngine
  process/    CommandRunner, CommandResult, CountingInputStream
  upload/     UploadStore
src/main/resources/
  application.yml
  static/openapi.yaml
```

`BackupInspector` 刻意獨立為一個類別：純函式、無 IO 副作用（接收 `InputStream`、回傳判定結果），是最容易撰寫測試也最需要測試覆蓋的一塊邏輯。

---

## 12. 已知限制與取捨

### 12.1 上傳本身不是非同步的

幾百 MB 的 multipart 必須完整傳輸完畢，HTTP 連線才會收到 `202`。cluster 內網通常為數秒到一分鐘，但需確認 Ingress 與呼叫端的 timeout 設定足夠。**這是傳輸時間，與「還原需時十分鐘」是不同的兩件事。** 強制 gzip 已顯著緩解此問題。

**連帶影響**：`409` 名稱衝突要等檔案傳完才會回應。Spring 的 multipart 預設會先接收完整個 body（Tomcat 直接寫磁碟，不吃記憶體）才進入 Controller。

要做到 fail-fast 需改用 streaming multipart API 自行解析 part，在讀取檔案 part 前先驗證 metadata —— 需手寫解析程式碼。以內部工具而言接受此延遲：代價僅為白傳一次檔案，且呼叫端可先 `GET` 查詢名稱是否被佔用。

### 12.2 Pod 重啟會遺失 job 狀態

記憶體 job 表在 Pod 重啟後全部消失。重啟前正在執行的還原，其子行程隨 Pod 一同終止，會在資料庫留下還原到一半的 database，且**重啟後服務無從得知它是半殘的** —— `GET /{name}` 會顯示 db 存在但 `restore` 為 `null`。

這是選擇記憶體 job 表換取簡單性的代價。**操作準則：重啟後若看到預期有還原的 database 其 `restore` 為 `null`，一律視為不可信，重新執行。**

此限制同時是 `replicas: 1` 的原因 —— 多副本下請求可能打到沒有該 job 記錄的 Pod。

### 12.3 MongoDB 的 `exists` 語意

MongoDB 沒有 `CREATE DATABASE` DDL，database 只有在寫入資料後才會出現在 `listDatabases()` 中。因此「建立空 database」（無 backup）在 MongoDB 上不會產生任何可見物件。

**處理方式**：`exists` 判定為「出現在 `listDatabases()` **或** 該 database 存在本服務建立的帳號」。如此建立帳號後 `exists` 即為 `true`，無需寫入 placeholder collection 污染資料。

`objectCount` 在此情況下為 `0`，`sizeBytes` 為 `0`。

### 12.4 `mongorestore` 密碼可見於行程列表

見 §7.4。單租戶 Pod 內無其他使用者，判定為可接受風險。

### 12.5 `progressPercent` 非精確進度

見 §4.2。判斷完成一律以 `status` 為準。

### 12.6 服務不記錄 database 與帳號的對應關係

沒有持久化儲存，因此無法在刪除時查出「這個 database 當初建了哪個帳號」。使用預設帳號名（等同 database 名）時無影響；使用自訂 `username` 時，呼叫端必須自行記住並在 `DELETE` 時帶上，否則帳號會遺留在實例上。

若日後此問題造成實際困擾，最小的解法是在 MariaDB / MongoDB 上以命名慣例（如帳號註解、或固定前綴）標記本服務建立的帳號，使刪除時可反查 —— 但這超出目前範圍，不納入本次實作。

---

## 13. 決策摘要

| 決策 | 選擇 | 出處 |
|---|---|---|
| 操作層級 | 既有實例上的 database，不佈建 K8s 資源 | §1 |
| 連線目標 | 各一個固定實例，啟動時設定 | §8 |
| MongoDB 備份格式 | `mongodump --archive --gzip` | §4.1 |
| MariaDB 備份格式 | `mysqldump \| gzip`，**強制壓縮** | §5.2 |
| 還原引擎 | CLI（`mariadb` / `mongorestore`） | §5.1 |
| 還原模式 | 非同步 + job 狀態查詢 + 即時 DB 現況查詢 | §6.2 |
| Job 儲存 | 記憶體，單 replica | §12.2 |
| 上傳暫存 | 串流至 emptyDir | §3.3 |
| 認證 | Spring Security Basic Auth | §7.1 |
| 名稱衝突 | 預設 `409`，`overwrite=true` 可強制覆蓋 | §4.1 |
| 帳號佈建 | 建立 db 時一併建立 user + 授權，帳密只回傳一次 | §4.1 |
| 名稱規則 | `^[a-zA-Z][a-zA-Z0-9_]{0,63}$`（不允許連字號） | §4.5 |
| 還原失敗處置 | 保留半殘 database，不自動 `DROP` | §6.4 |
| MongoDB 名稱不符 | 不新增欄位，以 `--nsInclude` + 還原後驗證處理 | §5.3 §5.4 |
