// MongoDB 集合索引初始化脚本
// 用法：mongosh "mongodb://localhost:27017/employee_mongo" sql/mongo_indexes.js

const db = db.getSiblingDB("employee_mongo");

// 工号唯一：对应业务上的“工号不重号”，也是投影幂等的过滤键
db.employees.createIndex({ emp_no: 1 }, { unique: true, name: "uk_emp_no" });

// 列表页常用组合：按部门筛选 + 只查未删除
db.employees.createIndex({ department: 1, is_deleted: 1 }, { name: "idx_department_deleted" });

// 姓名普通索引，便于后续按姓名检索
db.employees.createIndex({ name: 1 }, { name: "idx_name" });

print("employees 集合索引：");
printjson(db.employees.getIndexes());
