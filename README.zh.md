# EasyDataHouse — 极轻量化数据中台

<p align="center">
  <strong>基于 ClickHouse · 纯 SQL 数据全链路 · Docker 一键部署 · 单人可运维</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Java-21-orange?logo=openjdk" alt="Java 21">
  <img src="https://img.shields.io/badge/Spring_Boot-3.3-brightgreen?logo=springboot" alt="Spring Boot 3.3">
  <img src="https://img.shields.io/badge/Vue-3.x-4FC08D?logo=vuedotjs" alt="Vue 3">
  <img src="https://img.shields.io/badge/ClickHouse-24.x-FFCC01?logo=clickhouse" alt="ClickHouse 24">
  <img src="https://img.shields.io/badge/MySQL-8.0-4479A1?logo=mysql" alt="MySQL 8.0">
  <img src="https://img.shields.io/badge/Flink-1.19-E6526F?logo=apacheflink" alt="Flink 1.19">
</p>

---

## 一、项目简介

**EasyDataHouse** 是一个面向中小团队（5-500 人）的**极轻量化数据中台**，核心理念是**用 ClickHouse 单引擎替代 Hadoop 全家桶**，将传统 8-12 个组件压缩至 2-3 个，实现"纯 SQL 完成全链路数据处理"。

### 为什么选择 EasyDataHouse？

| 痛点 | 传统方案 | EasyDataHouse |
|------|----------|---------------|
| 组件过多 | HDFS + Hive + Spark + Flink + ZK + ... (8-12 个) | ClickHouse + MySQL (2-3 个) |
| 学习门槛 | 需掌握 Java/Scala + SQL + 多组件运维 | 只需 SQL |
| 部署周期 | 2-4 周 | `docker compose up -d` 10 分钟 |
| 运维人力 | 3-5 人 | 1 人即可 |
| 年成本 | 50 万+ | 5 万以内 |

### 核心设计哲学

- **单引擎**：ClickHouse 统一存储、计算、查询，告别多组件协同
- **纯 SQL**：ELT 模式 —— 数据接入 → ClickHouse → SQL 物化视图加工 → API 输出
- **一键部署**：Docker Compose 全栈编排，10 分钟内上线
- **开箱即用**：前端可视化操作 + AI 数据开发助手，降低使用门槛

---

## 二、系统架构

```
┌─────────────────────────────────────────────────────────────┐
│                        用户入口                              │
│    数据工程师 │ 业务分析师 │ 运维人员 │ 业务开发 │ AI 助手   │
└──────────────────────────┬──────────────────────────────────┘
                           ▼
┌─────────────────────────────────────────────────────────────┐
│                    EasyDataHouse                             │
│  ┌──────────┬──────────┬──────────┬──────────┬──────────┐   │
│  │ 数据接入  │ 数据开发  │ 资产管理  │ 数据服务  │ AI 助手  │   │
│  │ DataX    │ SQL编辑器 │ 数据地图  │ API发布  │ Agent    │   │
│  │ FlinkCDC │ 物化视图  │ 指标字典  │ SQL→API  │ LLM      │   │
│  │ Kafka    │ 定时调度  │ 数据血缘  │ 限流鉴权  │ 工具集   │   │
│  └──────────┴──────────┴──────────┴──────────┴──────────┘   │
└──────────────────────────┬──────────────────────────────────┘
                           │
          ┌────────────────┼────────────────┐
          ▼                ▼                ▼
   ┌─────────────┐  ┌───────────┐  ┌─────────────┐
   │  ClickHouse  │  │   MySQL   │  │  LLM 服务   │
   │  OLAP引擎    │  │  元数据库  │  │  AI推理     │
   └─────────────┘  └───────────┘  └─────────────┘
```

### 数据流转 (ELT)

```
外部数据源 (MySQL/PG/Kafka/File)
        │
        ▼ DataX / Flink CDC / Kafka Engine
  ┌─────────────────┐
  │  ODS (贴源层)    │  ← 原始数据直接入库
  └────────┬────────┘
           │ 物化视图
           ▼
  ┌─────────────────┐
  │  DWD (明细层)    │  ← 清洗、去重、关联
  └────────┬────────┘
           │ 物化视图 / 定时SQL
     ┌─────┴─────┐
     ▼           ▼
┌─────────┐ ┌─────────┐
│   DWS   │ │   DIM   │  ← 汇总层 + 维度层
│ (汇总层) │ │ (维度层) │
└────┬────┘ └─────────┘
     │ 物化视图
     ▼
┌─────────┐
│   ADS   │  ← 应用层，对外输出
│ (应用层) │
└────┬────┘
     │ API / DataX
     ▼
  外部消费者 (BI工具 / 业务系统 / 结果MySQL)
```

---

## 三、技术栈

### 后端

| 组件 | 技术 | 版本 |
|------|------|------|
| 语言 | Java | **21** |
| 框架 | Spring Boot | 3.3.5 |
| ORM | MyBatis-Plus | 3.5.7 |
| 数据库迁移 | Flyway | 10.21 |
| 认证 | JWT (jjwt) | 0.12.6 |
| 加密 | Jasypt | 3.0.5 |
| 对象映射 | MapStruct | 1.6.3 |
| 定时任务 | Quartz | (Spring内置) |
| 测试 | JUnit 5 + Mockito + JaCoCo | — |
| 构建 | Maven | 多模块 |

### 前端

| 组件 | 技术 | 版本 |
|------|------|------|
| 框架 | Vue 3 + TypeScript | 3.5 |
| 构建 | Vite | 8.x |
| UI 库 | Element Plus | 2.13 |
| 状态管理 | Pinia | 3.x |
| 路由 | Vue Router | 5.x |
| 图表 | ECharts + vue-echarts | 6.0 / 8.0 |
| 代码编辑器 | Monaco Editor | 0.55 |
| HTTP | Axios | 1.15 |

### 基础设施

| 组件 | 技术 | 说明 |
|------|------|------|
| OLAP 引擎 | ClickHouse 24.x LTS | 单引擎统一存储+计算+查询 |
| 元数据库 | MySQL 8.0 | 仅存元数据，不存业务数据 |
| 批量同步 | DataX | 阿里开源，JDBC 批量拉取 |
| 实时同步 | Flink CDC | MySQL binlog → ClickHouse |
| 消息队列 | Kafka | 实时事件流接入 |
| Web 服务器 | Nginx | 反向代理 + 静态资源 |
| 容器化 | Docker + Docker Compose | 一键编排部署 |
| 文档站 | VitePress | 静态文档站点 |

---

## 四、功能模块

### 4.1 数据接入

- **数据源管理**：支持 MySQL、PostgreSQL、ClickHouse、Kafka、文件 等数据源接入
- **连接测试**：多类型适配器，密码 AES-256 加密存储
- **DataX 批量同步**：模板化配置，全量/增量定时同步，执行日志追踪
- **Flink CDC 实时同步**：MySQL binlog → ClickHouse，INSERT/UPDATE/DELETE 全追踪
- **Kafka 实时消费**：ClickHouse Kafka Engine 直接消费，无需中间处理
- **文件导入**：CSV/JSON 文件上传导入

### 4.2 数据开发

- **在线 SQL 编辑器**：Monaco Editor 驱动，语法高亮、自动补全、多标签页
- **只读安全查询**：自动审计日志，DDL/DML 操作拦截
- **物化视图管理**：分层校验（ODS→DWD, DWD→DWS），所见即所得
- **定时调度**：Quartz Cron 调度 SQL 任务和 DataX 作业

### 4.3 资产管理

- **数据地图**：按 ODS/DWD/DWS/ADS/DIM 分层展示，ClickHouse 系统表自动发现
- **表结构预览**：一键查看表字段、索引、分区信息及样例数据
- **指标字典**：原子指标 / 派生指标 / 复合指标，SQL 表达式定义，可复用
- **数据血缘**：基于物化视图链的简单血缘追踪

### 4.4 数据服务

- **API 发布**：SQL 查询 → 参数化 → 一键生成 RESTful API（`{{param}}` 占位符）
- **API 网关**：API Key / JWT 双重鉴权，Guava 限流，SELECT-only 安全校验
- **API 分析**：调用日志、响应时间统计
- **数据回流**：ADS → MySQL 业务库数据回流（DataX clickhousereader → mysqlwriter）
  - 支持全量覆盖、增量追加、更新或插入（UPSERT）三种策略

### 4.5 AI 数据开发助手

- **自然语言交互**：用自然语言描述需求，AI 自动规划执行步骤
- **Plan-Confirm-Execute**：AI 提案 → 用户确认 → 自动执行，安全可控
- **多 LLM 支持**：OpenAI / DeepSeek / 通义千问 / 文心一言 / Ollama 本地模型
- **自描述工具体系**：工具注册、权限控制、异步执行
- **专家知识系统**：内置 ClickHouse 最佳实践、分层规则、SQL 优化建议
- **SSE 流式响应**：实时流式输出，体验流畅

### 4.6 运维安全

- **审计日志**：全操作审计（SQL_EXECUTE, DATA_EXPORT, API_PUBLISH, TASK_CREATE...）
- **RBAC 权限**：`模块:操作` 粒度权限控制（如 `ingestion:datasource:create`）
- **JWT 认证**：Token 刷新机制，BCrypt 密码加密
- **凭证加密**：Jasypt AES-256 加密数据源连接密码
- **健康检查**：Spring Boot Actuator `/actuator/health`

---

## 五、快速开始

### 环境要求

- **Docker** & **Docker Compose** >= 3.8
- 服务器建议：4C/8G/100G 以上

### 5.1 一键部署（推荐）

```bash
# 1. 克隆项目
git clone https://github.com/easydatahouse/easydatahouse.git
cd easydatahouse

# 2. 配置环境变量（可选，默认值即可运行）
cp .env.example .env
# 编辑 .env 修改密码等配置

# 3. 一键启动
docker compose up -d

# 4. 访问
# 前端: http://localhost
# 默认账号: admin / admin123
```

### 5.2 服务端口

| 服务 | 端口 | 说明 |
|------|------|------|
| Nginx (前端) | 80 | Vue SPA 静态资源 |
| 后端 API | 8080 | Spring Boot REST API |
| ClickHouse HTTP | 8123 | 查询接口 |
| ClickHouse TCP | 9000 | 原生协议 |
| MySQL | 3306 | 元数据库 |

### 5.3 本地开发

```bash
# 后端
cd easydatahouse-server
mvn clean install -DskipTests
cd edh-admin
mvn spring-boot:run -Dspring-boot.run.profiles=local

# 前端
cd easydatahouse-web
npm install
npm run dev

# 文档站
cd easydatahouse-site
npm install
npm run docs:dev
```

---

## 六、项目结构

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

## 七、界面预览

> 以下为系统核心界面截图。

| 模块 | 界面预览 |
|------|----------|
| 工作台 | ![dashboard](docs/images/dashboard.png) |
| SQL 编辑器 | ![sql-editor](docs/images/sql-editor.png) |
| 数据地图 | ![data-map](docs/images/data-map.png) |
| API 发布 | ![api-publish](docs/images/api-publish.png) |
| 数据开发Agent | ![api-publish](docs/images/ai-agent-chat.png) |
| 数据专家集 | ![api-publish](docs/images/ai-agent-profiles.png) |
| 专家定义 | ![api-publish](docs/images/ai-agent-edit.png) |
| 实时监控 | ![api-publish](docs/images/monitor.png) |

---

## 八、许可证

MIT License. Copyright (c) 2026 cleaner-jp.  Business Cooperation：easydatahouse@163.com

---

<p align="center">
  <sub>Made with ❤️ for the team data community</sub>
</p>

