-- =============================================================
-- 员工信息管理系统 - 完整建表脚本（MySQL 权威库）
-- 架构：MySQL 权威库 + MongoDB 派生库 + Outbox 事件同步
-- 数据库：employee_db
-- =============================================================

CREATE DATABASE IF NOT EXISTS employee_db
    DEFAULT CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;
USE employee_db;

-- -------------------------------------------------------------
-- 1. 员工表（权威库）
--    - emp_no：工号，系统自动生成（EMP+时间戳），全局唯一
--    - salary：薪资，必填
--    - is_deleted：软删除标记，0 正常 / 1 已删除
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS employees (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    emp_no      VARCHAR(20)   NOT NULL COMMENT '工号，系统自动生成（EMP+时间戳）',
    name        VARCHAR(50)   NOT NULL COMMENT '姓名',
    department  VARCHAR(50)   NOT NULL COMMENT '部门',
    position    VARCHAR(50)   NOT NULL COMMENT '职位',
    salary      DECIMAL(10,2) NOT NULL DEFAULT 0.00 COMMENT '薪资',
    is_deleted  TINYINT(1)    NOT NULL DEFAULT 0 COMMENT '软删除标记：0 正常，1 已删除',
    created_at  TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    UNIQUE KEY uk_emp_no (emp_no),
    KEY idx_department (department),
    KEY idx_is_deleted (is_deleted)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='员工表（MySQL 权威库）';

-- -------------------------------------------------------------
-- 2. 薪资变更留痕表（F4）
--    每次修改薪资记录「修改前 / 修改后 / 修改时间」
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS salary_history (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    emp_id      INT           NOT NULL COMMENT '员工 id（employees.id）',
    emp_no      VARCHAR(20)   NOT NULL COMMENT '工号快照',
    old_salary  DECIMAL(10,2) NOT NULL COMMENT '修改前薪资',
    new_salary  DECIMAL(10,2) NOT NULL COMMENT '修改后薪资',
    changed_at  TIMESTAMP     NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '修改时间',
    KEY idx_emp_id (emp_id),
    CONSTRAINT fk_salary_history_employee
        FOREIGN KEY (emp_id) REFERENCES employees (id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='薪资变更历史（F4 修改留痕）';

-- -------------------------------------------------------------
-- 3. Outbox 事件表
--    业务数据与事件在同一本地事务中写入，再由同步任务搬运到 MongoDB
-- -------------------------------------------------------------
CREATE TABLE IF NOT EXISTS outbox (
    id          INT AUTO_INCREMENT PRIMARY KEY,
    event_type  VARCHAR(50) NOT NULL COMMENT '事件类型：CREATE_EMPLOYEE / UPDATE_SALARY / DELETE_EMPLOYEE',
    payload     JSON        NOT NULL COMMENT '事件载荷（员工数据 / 薪资 / 删除标记）',
    status      VARCHAR(20) NOT NULL DEFAULT 'PENDING' COMMENT 'PENDING 待同步，DONE 已完成',
    created_at  TIMESTAMP   NOT NULL DEFAULT CURRENT_TIMESTAMP COMMENT '创建时间',
    KEY idx_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='Outbox 事件表';

-- -------------------------------------------------------------
-- 4. 已有库升级脚本（表已存在时执行，全新安装可忽略）
-- -------------------------------------------------------------
-- ALTER TABLE employees ADD COLUMN emp_no VARCHAR(20) NULL AFTER id;
-- ALTER TABLE employees ADD COLUMN salary DECIMAL(10,2) NOT NULL DEFAULT 0.00 AFTER position;
-- UPDATE employees SET emp_no = CONCAT('EMP', LPAD(id, 6, '0')) WHERE emp_no IS NULL;
-- ALTER TABLE employees MODIFY emp_no VARCHAR(20) NOT NULL,
--     ADD UNIQUE KEY uk_emp_no (emp_no);
-- （salary_history / outbox 使用上方 CREATE TABLE IF NOT EXISTS 即可）
