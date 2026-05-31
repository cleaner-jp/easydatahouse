# EasyDataHouse — Ultra-Lightweight Data Platform

<p align="center">
  <strong>ClickHouse-Powered · Pure SQL Pipeline · Docker One-Click Deploy · Single-Person Operations</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Java-21-orange?logo=openjdk" alt="Java 21">
  <img src="https://img.shields.io/badge/Spring_Boot-3.3-brightgreen?logo=springboot" alt="Spring Boot 3.3">
  <img src="https://img.shields.io/badge/Vue-3.x-4FC08D?logo=vuedotjs" alt="Vue 3">
  <img src="https://img.shields.io/badge/ClickHouse-24.x-FFCC01?logo=clickhouse" alt="ClickHouse 24">
  <img src="https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql" alt="MySQL 8.0">
  <img src="https://img.shields.io/badge/Flink-1.19-E6526F?logo=apacheflink" alt="Flink 1.19">
</p>

> **Language**: [中文文档](README.zh.md) | English

---

## 1. Overview

**EasyDataHouse** is an **ultra-lightweight data platform** designed for small-to-medium teams (5-500 people). Its core philosophy is to **replace the entire Hadoop ecosystem with a single ClickHouse engine**, compressing the traditional 8-12 components down to 2-3, enabling "pure SQL for end-to-end data pipelines."

### Why EasyDataHouse?

| Pain Point | Traditional Approach | EasyDataHouse |
|------------|---------------------|---------------|
| Too many components | HDFS + Hive + Spark + Flink + ZK + ... (8-12) | ClickHouse + MySQL (2-3) |
| Steep learning curve | Java/Scala + SQL + multi-component ops | SQL only |
| Deployment time | 2-4 weeks | `docker compose up -d` in 10 minutes |
| Ops headcount | 3-5 people | 1 person |
| Annual cost | $70,000+ | Under $7,000 |

### Core Design Philosophy

- **Single Engine**: ClickHouse unifies storage, compute, and query — no more multi-component orchestration
- **Pure SQL Pipeline**: ELT pattern — ingest → ClickHouse → SQL materialized views → API output
- **One-Click Deploy**: Full-stack Docker Compose, production-ready in 10 minutes
- **Batteries Included**: Visual UI operations + AI Data Development Assistant, minimal learning curve

---

## 2. System Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                       User Entry Points                       │
│  Data Engineers │ Business Analysts │ DevOps │ Devs │ AI     │
└──────────────────────────┬──────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                    EasyDataHouse                             │
│  ┌──────────┬──────────┬──────────┬──────────┬──────────┐   │
│  │Ingestion │Development│  Asset   │  Service │ AI Agent │   │
│  │ DataX    │SQL Editor│Data Map  │API Publish│ Agent   │   │
│  │Flink CDC │Mat. View │Metrics   │ SQL→API  │ LLM     │   │
│  │ Kafka    │Scheduler │Lineage   │RateLimit │ Tools   │   │
│  └──────────┴──────────┴──────────┴──────────┴──────────┘   │
└──────────────────────────┬──────────────────────────────────┘
                           │
          ┌────────────────┼────────────────┐
          ▼                ▼                ▼
   ┌─────────────┐  ┌───────────┐  ┌─────────────┐
   │  ClickHouse  │  │   MySQL   │  │  LLM Service│
   │  OLAP Engine │  │  Metadata │  │  AI Infer   │
   └─────────────┘  └───────────┘  └─────────────┘
```

### Data Flow (ELT)

```
External Sources (MySQL/PG/Kafka/File)
        │
        ▼ DataX / Flink CDC / Kafka Engine
  ┌─────────────────┐
  │  ODS (Raw Layer) │  ← Raw data as-is
  └────────┬────────┘
           │ Materialized Views
           ▼
  ┌─────────────────┐
  │  DWD (Detail)    │  ← Cleaned, deduplicated, joined
  └────────┬────────┘
           │ Materialized Views / Scheduled SQL
     ┌─────┴─────┐
     ▼           ▼
┌─────────┐ ┌─────────┐
│   DWS   │ │   DIM   │  ← Aggregated + Dimension
│(Summary)│ │(Dimension)│
└────┬────┘ └─────────┘
     │ Materialized Views
     ▼
┌─────────┐
│   ADS   │  ← Application layer for external consumption
│  (App)  │
└────┬────┘
     │ API / DataX
     ▼
  External Consumers (BI Tools / Business Apps / Result MySQL)
```

---

## 3. Tech Stack

### Backend

| Component | Technology | Version |
|-----------|-----------|---------|
| Language | Java | **21** |
| Framework | Spring Boot | 3.3.5 |
| ORM | MyBatis-Plus | 3.5.7 |
| DB Migration | Flyway | 10.21 |
| Auth | JWT (jjwt) | 0.12.6 |
| Encryption | Jasypt | 3.0.5 |
| Object Mapping | MapStruct | 1.6.3 |
| Scheduling | Quartz | (Spring built-in) |
| Testing | JUnit 5 + Mockito + JaCoCo | — |
| Build | Maven | Multi-module |

### Frontend

| Component | Technology | Version |
|-----------|-----------|---------|
| Framework | Vue 3 + TypeScript | 3.5 |
| Build | Vite | 8.x |
| UI Library | Element Plus | 2.13 |
| State | Pinia | 3.x |
| Router | Vue Router | 5.x |
| Charts | ECharts + vue-echarts | 6.0 / 8.0 |
| Code Editor | Monaco Editor | 0.55 |
| HTTP | Axios | 1.15 |

### Infrastructure

| Component | Technology | Notes |
|-----------|-----------|-------|
| OLAP Engine | ClickHouse 24.x LTS | Unified storage + compute + query |
| Metadata DB | MySQL 8.0 | Metadata only, no business data |
| Batch Sync | DataX | Alibaba open-source JDBC batch |
| Real-time Sync | Flink CDC | MySQL binlog → ClickHouse |
| Message Queue | Kafka | Real-time event ingestion |
| Web Server | Nginx | Reverse proxy + static assets |
| Containerization | Docker + Docker Compose | One-click orchestration |
| Docs Site | VitePress | Static documentation |

---

## 4. Features

### 4.1 Data Ingestion

- **Data Source Management**: MySQL, PostgreSQL, ClickHouse, Kafka, File sources
- **Connection Testing**: Multi-type adapters with AES-256 encrypted passwords
- **DataX Batch Sync**: Templated full/incremental sync with execution logs
- **Flink CDC Real-time**: MySQL binlog → ClickHouse with INSERT/UPDATE/DELETE tracking
- **Kafka Real-time**: Direct ClickHouse Kafka Engine consumption
- **File Import**: CSV/JSON upload import

### 4.2 Data Development

- **Online SQL Editor**: Monaco Editor with syntax highlighting, autocomplete, multi-tab
- **Read-only Safe Queries**: Auto audit logging, DDL/DML interception
- **Materialized Views**: Layer validation (ODS→DWD, DWD→DWS)
- **Scheduled Tasks**: Quartz Cron-based SQL and DataX job scheduling

### 4.3 Asset Management

- **Data Map**: ODS/DWD/DWS/ADS/DIM layered catalog with auto-discovery from ClickHouse
- **Table Preview**: One-click schema, index, partition, and sample data preview
- **Metrics Dictionary**: Atomic/derived/composite metrics with reusable SQL expressions
- **Data Lineage**: Simple lineage tracking via materialized view chains

### 4.4 Data Service

- **API Publishing**: SQL → parameterized → one-click RESTful API (`{{param}}` placeholders)
- **API Gateway**: API Key / JWT dual auth, Guava rate limiting, SELECT-only safety
- **API Analytics**: Call logs and response time tracking
- **Data Reflow**: ADS → MySQL via DataX (clickhousereader → mysqlwriter)
  - Full overwrite, incremental append, or UPSERT strategies

### 4.5 AI Data Development Assistant

- **Natural Language Interaction**: Describe requirements in plain language, AI plans and executes
- **Plan-Confirm-Execute**: AI proposes → user confirms → auto-execute, safe and controlled
- **Multi-LLM Support**: OpenAI / DeepSeek / Qwen / ERNIE / Ollama local models
- **Self-Describing Tools**: Tool registration, permission control, async execution
- **Expert Knowledge System**: Built-in ClickHouse best practices, layer rules, SQL optimization
- **SSE Streaming**: Real-time streaming responses for smooth user experience

### 4.6 Operations & Security

- **Audit Logging**: Full operation audit (SQL_EXECUTE, DATA_EXPORT, API_PUBLISH, TASK_CREATE...)
- **RBAC**: `module:action` granular permissions (e.g., `ingestion:datasource:create`)
- **JWT Auth**: Token refresh mechanism, BCrypt password encryption
- **Credential Encryption**: Jasypt AES-256 for datasource connection passwords
- **Health Check**: Spring Boot Actuator `/actuator/health`

---

## 5. Quick Start

### Prerequisites

- **Docker** & **Docker Compose** >= 3.8
- Recommended server: 4C/8G/100GB+

### 5.1 One-Click Deploy (Recommended)

```bash
# 1. Clone the repository
git clone https://github.com/easydatahouse/easydatahouse.git
cd easydatahouse

# 2. Configure environment (optional, defaults work)
cp .env.example .env
# Edit .env to change passwords etc.

# 3. One-click startup
docker compose up -d

# 4. Access
# Frontend: http://localhost
# Default credentials: admin / admin123
```

### 5.2 Service Ports

| Service | Port | Description |
|---------|------|-------------|
| Nginx (Frontend) | 80 | Vue SPA static assets |
| Backend API | 8080 | Spring Boot REST API |
| ClickHouse HTTP | 8123 | Query interface |
| ClickHouse TCP | 9000 | Native protocol |
| MySQL | 3306 | Metadata database |

### 5.3 Local Development

```bash
# Backend
cd easydatahouse-server
mvn clean install -DskipTests
cd edh-admin
mvn spring-boot:run -Dspring-boot.run.profiles=local

# Frontend
cd easydatahouse-web
npm install
npm run dev

# Documentation site
cd easydatahouse-site
npm install
npm run docs:dev
```

---

## 6. Project Structure

```
easydatahouse/
├── easydatahouse-server/       # 后端 (Spring Boot 多模块)
│   ├── edh-admin/              # 入口模块（启动类 + 配置）
│   ├── edh-common/             # 公共模块（常量/异常/工具/响应封装）
│   ├── edh-system/             # 系统模块（用户/角色/权限/审计）
│   ├── edh-ingestion/          # 数据接入（数据源/DataX/FlinkCDC）
│   ├── edh-development/        # 数据开发（SQL编辑器/物化视图/调度）
│   ├── edh-asset/              # 资产管理（数据地图/指标字典/血缘）
│   ├── edh-dataservice/        # 数据服务（API发布/网关/数据回流）
│   ├── edh-ops/                # 运维监控（监控大盘/慢查询分析）
│   └── edh-agent/              # AI 数据开发助手（Agent/LLM/工具体系）
├── easydatahouse-web/          # 前端 (Vue 3 + TS + Element Plus)
│   └── src/views/              # 页面组件（按模块组织）
├── easydatahouse-site/         # 文档站点 (VitePress)
├── docs/                       # 文档
├── docker-compose.yml          # 全栈编排
├── docker-compose-app.yml      # 仅应用编排
├── Dockerfile                  # 后端镜像
├── nginx.conf                  # Nginx 配置
└── .env.example                # 环境变量模板
```

---

## 8. Screenshots

> Below are screenshots of key interfaces. 

| 模块          | 界面预览                                                     |
| ------------- | ------------------------------------------------------------ |
| 工作台        | ![dashboard](file://D:\codes\myOpenCodes\easydatahouse\docs\images\dashboard.png?lastModify=1780222152) |
| SQL 编辑器    | ![sql-editor](file://D:\codes\myOpenCodes\easydatahouse\docs\images\sql-editor.png?lastModify=1780222152) |
| 数据地图      | ![data-map](file://D:\codes\myOpenCodes\easydatahouse\docs\images\data-map.png?lastModify=1780222152) |
| API 发布      | ![api-publish](file://D:\codes\myOpenCodes\easydatahouse\docs\images\api-publish.png?lastModify=1780222152) |
| 数据开发Agent | ![api-publish](file://D:\codes\myOpenCodes\easydatahouse\docs\images\ai-agent-chat.png?lastModify=1780222152) |
| 数据专家集    | ![api-publish](file://D:\codes\myOpenCodes\easydatahouse\docs\images\ai-agent-profiles.png?lastModify=1780222152) |
| 专家定义      | ![api-publish](file://D:\codes\myOpenCodes\easydatahouse\docs\images\ai-agent-edit.png?lastModify=1780222152) |
| 实时监控      | ![api-publish](file://D:\codes\myOpenCodes\easydatahouse\docs\images\monitor.png?lastModify=1780222152) |

---

## 12. License

MIT License. Copyright (c) 2026 cleaner-jp.  Business Cooperation：easydatahouse@163.com

---

<p align="center">
  <sub>Made with ❤️ for the team data community</sub>
</p>

