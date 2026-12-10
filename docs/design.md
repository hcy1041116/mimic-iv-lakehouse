# 設計文件：MIMIC-IV Lakehouse

這份文件說明管線要做什麼、資料怎麼流、每一層怎麼轉換、輸出哪些表，以及品質怎麼控制。只講設計，不放程式碼；每個決定的完整理由在 [ADR](adr/)，名詞定義在 [GLOSSARY.md](../GLOSSARY.md)。文中的筆數都來自 MIMIC-IV 展示版的實際執行結果，本機和 Databricks Free Edition 跑出來的一樣。

## 1. 目標與範圍

**要解決的問題**：醫院系統匯出的關聯式表，不能直接拿來分析。裡面有髒資料（語言填 `?`、婚姻空白），同一位病人有好幾次住院，每次登記的人口資料可能不一樣。管線要把它整理成**可以信任、查得到來歷、筆數對得上**的分析表，而且同一份程式要能在本機和雲端平台上跑。

| | MVP 做的 | 不做（見第 7 節） |
|---|---|---|
| 來源 | `hosp` 的 `patients`、`admissions` 兩張表 | 已下載的其他 9 張 `hosp` 表（診斷、檢驗、處方、轉床等） |
| 批次 | 一個批次 `batch_001`，同一批可以重跑 | 第二批之後的增量處理 |
| 輸出 | 每位病人一列的病人表、住院表、每位病人住院次數 | FHIR 轉換 |
| 平台 | 本機（PySpark + Delta）、Databricks Free Edition | Azure Databricks、Microsoft Fabric |

**怎樣算成功**

- 每一層的筆數都核對過，結果寫進 `ops.row_count`；有一項對不上，整次執行就失敗
- 同一批重跑，除了載入時間，每張表逐列相同
- 兩個平台跑出相同的筆數

## 2. 架構總覽

```mermaid
flowchart TB
  subgraph run["執行：兩個入口呼叫同一個 run()"]
    direction LR
    local["本機<br/>src/pipeline.py"]
    dbx["Databricks<br/>notebooks/run_pipeline"]
    conf["設定檔<br/>conf/local.toml、conf/databricks.toml"]
    local --> conf
    dbx --> conf
  end
  subgraph lake["資料流：每一層都是 Delta 表"]
    direction LR
    src["來源 CSV<br/>patients、admissions"]
    bronze["Bronze<br/>原樣落地"]
    gate{{"品質規則<br/>error 擋下、warn 記錄"}}
    silver["Silver<br/>轉型別、挑最後一次住院"]
    gold["Gold<br/>SQL 彙總"]
    reject[("quality.reject<br/>被擋下和被記錄的資料")]
    ops[("ops.row_count<br/>每層筆數核對")]
    src --> bronze --> gate
    gate -->|通過| silver --> gold
    gate -->|違反規則| reject
    bronze -. 筆數 .-> ops
    silver -. 筆數 .-> ops
    gold -. 筆數 .-> ops
  end
  conf -. 決定來源檔和表放在哪裡 .-> lake
```

- **分層**：Bronze 什麼都收、原樣保存，出了問題可以回頭查；Silver 只放通過品質規則、型別正確的資料；Gold 是給分析用的彙總。
- **品質閘門在 Bronze 和 Silver 中間**：壞資料不進 Silver，但也不會消失，每一筆都寫進 `quality.reject`。
- **一份程式、兩個平台**：程式只寫「層.表」這種邏輯表名（例如 `silver.patient`），實際位置由設定檔決定：本機是 Delta 路徑，Databricks 是 Unity Catalog 的表（[ADR-0002](adr/0002-logical-table-names-and-env-config.md)）。兩個平台的入口都呼叫同一個 `run()`。

## 3. 資料流

```mermaid
flowchart TB
  p["patients.csv.gz<br/>100 行 + 表頭"] --> bp["bronze.patients<br/>100 列"]
  a["admissions.csv.gz<br/>275 行 + 表頭"] --> ba["bronze.admissions<br/>275 列"]
  ba --> qa{{"住院規則 5 條"}}
  bp --> qp{{"病人規則 4 條"}}
  qa -->|"通過 275（含 warn 20）"| sa["silver.admission<br/>275 列"]
  qa -->|"warn 20、error 0"| rj[("quality.reject<br/>20 筆")]
  qp -->|"通過 100"| sp["silver.patient<br/>100 列"]
  qp -.->|"error 0"| rj
  sa -->|"每位病人 admittime 最晚的那次住院"| sp
  sp --> gs["gold.patient_summary<br/>100 列，住院次數加總 275"]
  sa --> gs
```

### 每一層的契約

| 層 | 輸入 | 做什麼 | 輸出 | 一列代表 | 寫入方式 | 同一批重跑 |
|---|---|---|---|---|---|---|
| Bronze | 來源 CSV.gz | 照表頭拆欄，每一格存原始字串、不轉型別；格子數不對的行照收，整行原文放 `_corrupt_record`；加 `_source_file`、`_batch_id`、`_ingested_at` | `bronze.patients`、`bronze.admissions` | 來源檔的一行 | 只取代同一批（`replaceWhere _batch_id`） | 只換掉這一批，不疊加 |
| 品質規則 | Bronze 的這一批 | 去掉完全重複的行；每條規則算一欄 true／false；有 error 的列擋下 | `quality.reject` | 一條規則 × 一筆資料 | 只取代同一批、同一張來源表 | 只換自己那一份 |
| Silver 住院 | 通過的住院 | 五個時間欄位轉成 `TIMESTAMP_NTZ`，`hospital_expire_flag` 轉成整數；去掉 `_corrupt_record`、`_source_file`、`_ingested_at`，只留 `_batch_id` | `silver.admission` | 一次住院（`hadm_id`） | 整張覆寫 | 結果相同 |
| Silver 病人 | 通過的病人、`silver.admission` | `anchor_age`、`anchor_year` 轉整數，`dod` 轉日期；每位病人挑 `admittime` 最晚的住院，取它的婚姻、種族、語言；沒住過院的病人也留著 | `silver.patient` | 一位病人（`subject_id`） | 整張覆寫 | 結果相同 |
| Gold | `silver.patient`、`silver.admission` | SQL：每位病人住了幾次院，沒住過院的是 0 | `gold.patient_summary` | 一位病人 | 整張覆寫 | 結果相同 |
| 核對 | 每一層的筆數 | 6 項核對（第 5.4 節） | `ops.row_count` | 一次執行 × 一個核對點 | 附加 | 每跑一次多 6 列 |

幾個貫穿全部的原則：

- **業務鍵用來源的 id**（`subject_id`、`hadm_id`），不另外產生代理鍵，而且照字串保存：主鍵用來比對，不用來加減。
- **Bronze 不轉型別**：型別轉換的失敗留到 Silver，由規則決定要擋還是要記，Bronze 的原文永遠在（[ADR-0004](adr/0004-bronze-csv-as-raw-strings.md)）。
- **時間不帶時區**：來源的時間字串沒有時區，所以存成 `TIMESTAMP_NTZ`，session 時區固定 UTC，換平台、換時區都不會位移（[ADR-0003](adr/0003-timestamp-ntz-and-utc-session.md)）。日期被去識別化平移到 2110–2202 年，未來的日期是常態。
- **先檢查品質，再挑最新**：病人的人口資料從已經通過檢查的 `silver.admission` 挑，不從 Bronze 挑。

## 4. 資料模型

```mermaid
erDiagram
  silver_patient ||--o{ silver_admission : "subject_id"
  silver_patient ||--|| gold_patient_summary : "subject_id"
  silver_patient {
    string subject_id PK
    string gender
    int anchor_age
    int anchor_year
    string anchor_year_group
    date dod
    string marital_status "取自最後一次住院"
    string race "取自最後一次住院"
    string language "取自最後一次住院"
    string _batch_id
  }
  silver_admission {
    string subject_id FK
    string hadm_id PK
    timestamp_ntz admittime
    timestamp_ntz dischtime
    timestamp_ntz deathtime
    string admission_type
    string admit_provider_id
    string admission_location
    string discharge_location
    string insurance
    string language
    string marital_status
    string race
    timestamp_ntz edregtime
    timestamp_ntz edouttime
    int hospital_expire_flag
    string _batch_id
  }
  gold_patient_summary {
    string subject_id PK
    string gender
    int anchor_age
    bigint admission_count "住院次數，沒住過院是 0"
  }
  quality_reject {
    string batch_id
    string source_table "例如 bronze.admissions"
    string rule "例如 hadm_id_duplicate"
    string severity "error 或 warn"
    string record_key "那筆資料的主鍵"
    string record "整列原文，JSON"
  }
  ops_row_count {
    string batch_id
    string check_name
    bigint expected "從上一層推出來的筆數"
    bigint actual "這一層實際的筆數"
    boolean ok
    timestamp run_at
  }
```

圖裡的底線代表點：`silver_patient` 就是 `silver.patient`。Bronze 的兩張表沒畫：欄位和來源檔一樣、全部是字串，另外加上 `_corrupt_record`、`_source_file`、`_batch_id`、`_ingested_at` 四個中繼欄位。

## 5. 品質控制

### 5.1 規則

| 規則 | 用在 | 嚴重度 | 什麼時候違反 |
|---|---|---|---|
| `line_malformed` | 兩張表 | error | 格子數不對，整行原文在 `_corrupt_record` |
| `subject_id_missing`、`hadm_id_missing` | 病人、住院 | error | 主鍵空白 |
| `subject_id_duplicate`、`hadm_id_duplicate` | 病人、住院 | error | 同一批裡，同一個主鍵出現不只一列 |
| `gender_invalid` | 病人 | error | 性別不是 `M` 或 `F`，空白也算 |
| `admittime_invalid` | 住院 | error | 入院時間轉不成時間，空白也算 |
| `language_unknown` | 住院 | warn | 語言填 `?` |

- **error 和 warn 怎麼分**：看這個問題會不會讓下游算錯。主鍵、入院時間、格式壞掉，排序和計數就不可信，所以擋下；語言填 `?` 只是少一個描述，其他資料都對，所以照樣進 Silver，只記一筆。
- **重複怎麼處理**：每一格都一樣的行，是來源匯出了兩次，留一行、不算違規。同一個主鍵、內容卻不同的，兩列都擋下：同一批裡沒有修改時間或版本欄位，沒有根據判斷哪一列對，留哪一列都等於替來源系統做決定。
- **規則只為資料裡出現的情況設計**：展示版實際出現的問題見 [mimic-demo-findings.md](mimic-demo-findings.md)。

### 5.2 流程

```mermaid
flowchart TB
  b["Bronze 的這一批"] --> d["去掉完全重複的行"]
  d --> f["每條規則算一欄 true／false"]
  f --> e{"有任何 error 規則是 true？"}
  e -->|否| s["轉型別，寫進 Silver<br/>（warn 是 true 也一樣）"]
  e -->|是| x["不進 Silver"]
  f --> r["每一個 true 寫一筆 reject<br/>整列原文存成 JSON"]
  r --> q[("quality.reject")]
  s --> c{"6 項筆數核對都對得上？"}
  q --> c
  c -->|是| ok["執行成功"]
  c -->|否| fail["整次執行失敗（RuntimeError）"]
  ok --> o[("ops.row_count<br/>每次都附加 6 列")]
  fail --> o
```

### 5.3 reject 表

- **一列是「一條規則 × 一筆資料」**：一筆資料違反兩條規則就有兩列。這樣可以直接照規則分組數擋了幾筆，也能只挑 error 或只挑 warn。
- **所有來源表共用一張**：每多一張來源表不用多一張 reject 表，也能一次查一個批次總共擋下多少。代價是欄位沒辦法跟來源一樣，所以整列原文存成 JSON 字串（[ADR-0005](adr/0005-single-reject-table.md)）。
- **重跑只換自己那一份**：寫入條件是「同一批而且同一張來源表」，重跑住院表不會動到病人表的紀錄。

### 5.4 筆數核對

每一層都要對得上這個等式，三個數字各自從不同的地方數：

> Bronze 筆數 = Silver 筆數 + 被 error 擋下的資料筆數（從 reject 表數）+ 完全重複被去掉的筆數

| # | 核對 | 展示版的結果 |
|---|---|---|
| 1 | `bronze.patients` = 來源行數 − 表頭 | 100 = 100 |
| 2 | `bronze.admissions` = 來源行數 − 表頭 | 275 = 275 |
| 3 | `silver.admission` = Bronze − 擋下 − 去重 | 275 = 275 |
| 4 | `silver.patient` = Bronze − 擋下 − 去重 | 100 = 100 |
| 5 | `gold.patient_summary` 列數 = `silver.patient` 列數 | 100 = 100 |
| 6 | Gold 住院次數加總 = `silver.admission` 筆數 | 275 = 275 |

- 來源行數用純文字讀檔再數，不經過 CSV 解析，所以第 1、2 項是在驗證 CSV 解析有沒有多讀或少讀。
- 被擋下的筆數不是用減法算出來的，而是從 reject 表另外數。所以第 3、4 項是真的在核對，不是把等式湊平。
- 核對的結果不論成功或失敗都寫進 `ops.row_count`（成功或失敗都附加），之後可以查每次執行的紀錄。

## 6. 執行與部署

### 6.1 兩個平台的差異

| | 本機 | Databricks Free Edition |
|---|---|---|
| 入口 | `uv run python src/pipeline.py --env local` | Git folder 打開 `notebooks/run_pipeline`，serverless 執行 Run all |
| 設定檔 | `conf/local.toml` | `conf/databricks.toml` |
| 來源檔 | repo 底下的 `data/` | Unity Catalog Volume `/Volumes/mimic_demo/landing/mimic_iv_demo` |
| 表放在哪 | `output/lakehouse/<層>/<表>` 的 Delta 路徑 | `mimic_demo.<層>.<表>` 的受管理表 |
| Spark session | 程式自己建，加上 Delta | 用平台提供的；程式先建好 5 個 schema |
| 共同點 | Python 3.12、Spark 4、只用 DataFrame API、session 時區 UTC | 同左 |

平台的限制和實測結果見 [databricks-free-edition.md](databricks-free-edition.md)。換到 Azure Databricks 或 Microsoft Fabric 的設計是只多一份設定檔，還沒實測。

### 6.2 一次執行的順序

```mermaid
sequenceDiagram
  autonumber
  participant E as 入口（pipeline.py 或 notebook）
  participant B as Bronze
  participant Q as 品質規則
  participant S as Silver
  participant G as Gold
  participant O as ops.row_count
  E->>E: 讀設定檔、取得 Spark session（時區 UTC）
  E->>B: 兩個來源檔各寫一批，只取代同一批
  E->>Q: 住院表的這一批套規則
  Q->>S: reject 寫進 quality.reject；通過的轉型別，覆寫 silver.admission
  E->>Q: 病人表的這一批套規則
  Q->>S: 通過的病人加上最後一次住院，覆寫 silver.patient
  E->>G: SQL 算每位病人的住院次數，覆寫 gold.patient_summary
  E->>O: 6 項核對附加寫入
  alt 全部對得上
    E->>E: 印出每一項 OK
  else 有一項對不上
    E->>E: RuntimeError，整次執行失敗
  end
```

### 6.3 重跑

- Bronze 和 reject 表依批次取代，Silver 和 Gold 整張覆寫，所以同一批跑幾次，結果都一樣；只有 `_ingested_at` 會變。
- `ops.row_count` 用附加寫入，每次執行留 6 列紀錄。兩個平台都實測過連跑兩次：累積 12 列，全部通過。

## 7. 已知限制與下一步

**已知限制**（展示版資料都沒有觸發，所以 MVP 沒處理）

- **被擋下的病人，住院還留在 `silver.admission`**：病人規則擋下一位病人時，他的住院沒有連帶擋下，第 6 項核對會失敗，但錯誤訊息看起來像 Gold 算錯。實驗：把一位有 3 次住院的病人性別改成 `X`，第 6 項變成 275 對 272。
- **核對在全部寫完之後才跑**：核對失敗時，Silver 和 Gold 已經是新的內容，沒有自動還原。
- **只有 `admittime` 有規則把關型別**：其他時間、日期、數字欄位轉不過去會變成 null，而且不記 reject。真實資料的測試確認一筆都沒有。
- **Silver 和 Gold 每次整張覆寫**：只保留最近一次執行的批次，第二批進來就要改成合併（MERGE）。
- **同一位病人兩次住院的 `admittime` 一樣時**，挑哪一筆不固定。真實資料 0 筆。
- **reject 的 JSON 不含 null 欄位**：值是 null 的欄位，JSON 裡直接沒有那個鍵。
- **批次名稱直接組進寫入條件**，沒有檢查格式；批次名稱由執行的人給。

**下一步**

1. 其他 `hosp` 表：診斷保留 `icd_version`（ICD-9 和 ICD-10 並存），檢驗保留院內代碼 `itemid`
2. 增量：一批一批載入新的匯出，同一筆資料以新批次為準，Silver 改成 MERGE
3. 醫院資料表 → FHIR 的轉換，用官方的 MIMIC-IV on FHIR 展示版對答案
4. 在 Azure Databricks 或 Microsoft Fabric 上用一份新的設定檔跑一次

## 8. 相關文件

| 文件 | 內容 |
|---|---|
| [ADR-0001](adr/0001-mimic-iv-demo-as-source.md) | 資料來源用 MIMIC-IV 展示版的醫院資料表 |
| [ADR-0002](adr/0002-logical-table-names-and-env-config.md) | 邏輯表名加各環境的設定 |
| [ADR-0003](adr/0003-timestamp-ntz-and-utc-session.md) | 時間存成 `TIMESTAMP_NTZ`，session 時區固定 UTC |
| [ADR-0004](adr/0004-bronze-csv-as-raw-strings.md) | Bronze 把 CSV 存成每欄的原始字串 |
| [ADR-0005](adr/0005-single-reject-table.md) | 所有來源共用一張 reject 表 |
| [GLOSSARY.md](../GLOSSARY.md) | 專案的名詞 |
| [mimic-demo-findings.md](mimic-demo-findings.md) | 實測的筆數和髒資料 |
| [databricks-free-edition.md](databricks-free-edition.md) | Free Edition 的限制和實測結果 |
| [LESSONS.md](../LESSONS.md) | 踩過的坑 |
