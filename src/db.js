require("dotenv").config();

const mysql = require("mysql2/promise");
const { Pool, types } = require("pg");

types.setTypeParser(20, (value) => Number(value));

let mysqlPool;
let pgPool;

function isPostgres() {
  return (process.env.DB_CLIENT || "mysql").toLowerCase() === "postgres";
}

function getMysqlPool() {
  if (!mysqlPool) {
    mysqlPool = mysql.createPool({
      host: process.env.MYSQL_HOST || "localhost",
      port: Number(process.env.MYSQL_PORT || 3306),
      user: process.env.MYSQL_USER || "root",
      password: process.env.MYSQL_PASSWORD || "",
      database: process.env.MYSQL_DATABASE || "item_management_db",
      waitForConnections: true,
      connectionLimit: Number(process.env.MYSQL_CONNECTION_LIMIT || 10),
      queueLimit: 0
    });
  }

  return mysqlPool;
}

function getPgPool() {
  if (!process.env.DATABASE_URL) {
    throw new Error("DATABASE_URL is required when DB_CLIENT=postgres");
  }

  if (!pgPool) {
    pgPool = new Pool({
      connectionString: process.env.DATABASE_URL,
      max: Number(process.env.PG_POOL_MAX || 5),
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 10000
    });
  }

  return pgPool;
}

async function dbQuery(mysqlSql, postgresSql, params = []) {
  if (isPostgres()) {
    const result = await getPgPool().query(postgresSql, params);
    return result.rows;
  }

  const [rows] = await getMysqlPool().execute(mysqlSql, params);
  return rows;
}

async function getConnection() {
  if (isPostgres()) {
    return getPgPool().connect();
  }

  return getMysqlPool().getConnection();
}

module.exports = {
  isPostgres,
  getMysqlPool,
  getPgPool,
  dbQuery,
  getConnection
};