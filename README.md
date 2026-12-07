# 员工信息管理系统（MongoDB + MySQL 双库）

## 1. 项目简介

面向人力资源部门的员工信息管理系统，采用 Flask + Jinja2 实现，包含：

- 员工新增（工号自动生成、薪资必填、技能为弹性字段）
- 员工列表（按部门筛选、按工号排序、每页 20 条分页）
- 部门统计（人数 / 平均薪资 / 最高薪资，MongoDB 聚合管道完成）
- 薪资修改与留痕（`salary_history` 记录修改前后值与时间）
- 软删除（不物理删除，列表自动过滤）
- 两库对账（员工总数、薪资总和、逐条差异清单）

## 2. 采用的架构类型

**多语言持久化（Polyglot Persistence）+ 权威库 / 派生库纵向分工 + Outbox 事件驱动最终一致。**

- MySQL 为权威库：员工主档、薪资流水、Outbox 事件表，负责事务与唯一约束；
- MongoDB 为派生库：员工宽表文档（含 skills 数组），负责列表查询、部门聚合；
- 同步为单向投影，禁止在同一个请求里直接双写两库。

## 3. 数据架构说明

### 3.1 MySQL 表

| 表 | 作用 | 关键约束 |
|---|---|---|
| `employees` | 员工主档（工号、姓名、部门、职位、薪资、软删除标记） | 主键 `id`、`emp_no` 唯一 |
| `salary_history` | 薪资变更留痕（修改前后薪资、时间） | 外键 `emp_id` |
| `outbox` | 事件表（事件类型、payload、状态） | `status` 索引 |

建表脚本：[sql/schema.sql](sql/schema.sql)

### 3.2 MongoDB 集合

| 集合 | 作用 | 索引 |
|---|---|---|
| `employees` | 员工宽表文档，`skills` 为数组型弹性字段 | `emp_no` 唯一、`department + is_deleted`、`name` |

索引脚本：[sql/mongo_indexes.js](sql/mongo_indexes.js)

### 3.3 同步与对账

1. 写请求只写 MySQL：业务数据 + `outbox`（`PENDING`）在同一事务内提交；
2. `sync_to_mongo()` 读取 `PENDING` 事件，按事件类型投影到 MongoDB：
   - `CREATE_EMPLOYEE`：以 MySQL 自增 id 作为 `_id` 做幂等 upsert；
   - `UPDATE_SALARY`：只更新 `salary`；
   - `DELETE_EMPLOYEE`：只把 `is_deleted` 置 1；
3. 投影成功后事件置为 `DONE`，失败则回滚保持 `PENDING` 等待重试；
4. `/reconcile` 对比两库未删除员工的总数与薪资总和，并输出缺档、薪资差异清单。

## 4. 运行步骤

```bash
# 1. 创建虚拟环境并安装依赖
python -m venv venv
venv\Scripts\activate
pip install flask pymysql pymongo

# 2. 准备配置（按需修改数据库口令）
copy .env.example .env

# 3. 初始化 MySQL 表结构
mysql -u root -p < sql/schema.sql

# 4. 初始化 MongoDB 索引
mongosh "mongodb://localhost:27017/employee_mongo" sql/mongo_indexes.js

# 5. 启动应用
python src/app.py
```

访问 http://127.0.0.1:5000/ ，输入姓名登录后进入员工列表。

辅助脚本：

```bash
python src/test_concurrency.py     # 10 线程并发新增
python src/mock_data.py 10000      # 批量造数（直接写 SQL）
python src/reconcile.py            # 命令行对账
```

## 5. Trae 使用说明

- 项目在 Trae 中打开，虚拟环境创建、依赖安装、服务启动与测试脚本均在内置终端执行；
- 源文件在 Trae 编辑器中编写，AI 对话用于分析报错与生成初稿，核心逻辑均按本人理解修改；
- 版本管理通过 Trae 的源代码管理面板完成暂存、提交与推送；提交信息使用 `feat:` / `fix:` / `docs:` / `refactor:` 前缀。

## 6. 验收对照表

| 编号 | 要求 | 当前状态 |
|---|---|---|
| F1 | 分页（20 条）、部门筛选、按工号排序 | 已实现；入职时间区间筛选未实现 |
| F2 | 员工详情（主档 + 技能/项目/证书） | 列表已展示技能；独立详情页未实现 |
| F3 | 工号自动生成、并发不重号 | 已实现（EMP+时间戳，MySQL 唯一索引兜底）；并发脚本已跑通 10 请求 |
| F4 | 薪资变更留痕 | 已实现（`salary_history`）；并发修改冲突提示未实现 |
| F5 | 软删除 | 已实现；恢复功能未实现 |
| F6 | 部门统计（人数/平均/最高/最低，人数降序） | 人数/平均/最高已实现；最低薪资、人数降序未实现 |
| F7 | 两库对账（缺档/薪资/状态） | 缺档、薪资差异已实现；状态差异未实现 |
| N1 | 10 线程并发新增无重号 | 脚本已提供并通过 |
| N2 | 1 万条下列表 P95 ≤ 200ms | 未实测，待补测试数据 |
| N3 | 同步延迟 P95 ≤ 1s | 未实测 |
| N4 | Worker 停机 10 分钟可恢复 | 当前为请求内同步，未实现独立 Worker |

> 本表如实反映当前实现进度，未完成项将在后续提交中补齐。
