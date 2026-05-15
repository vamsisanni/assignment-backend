require("dotenv").config();

const express = require("express");
const cors = require("cors");
const mysql = require("mysql2/promise");
const { Pool, types } = require("pg");

types.setTypeParser(20, (value) => Number(value));

const app = express();
const PORT = Number(process.env.PORT || 5000);

const allowedOrigins = (process.env.FRONTEND_URL || "")
  .split(",")
  .map((origin) => origin.trim())
  .filter(Boolean);

const corsOptions = {
  origin(origin, callback) {
    if (!origin || allowedOrigins.length === 0 || allowedOrigins.includes(origin)) {
      return callback(null, true);
    }

    return callback(new Error("This origin is not allowed by CORS"));
  },
  methods: ["GET", "POST", "PUT", "DELETE", "OPTIONS"],
  allowedHeaders: ["Content-Type", "Authorization"],
  credentials: true
};

app.disable("x-powered-by");
app.use(cors(corsOptions));
app.use(express.json({ limit: "1mb" }));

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

function asyncHandler(callback) {
  return function handler(req, res, next) {
    Promise.resolve(callback(req, res, next)).catch(next);
  };
}

function parseId(value) {
  const id = Number(value);
  return Number.isInteger(id) && id > 0 ? id : null;
}

function isValidDate(value) {
  if (typeof value !== "string") {
    return false;
  }

  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) {
    return false;
  }

  const date = new Date(`${value}T00:00:00.000Z`);
  return !Number.isNaN(date.getTime()) && date.toISOString().slice(0, 10) === value;
}

function normalizeBoolean(value) {
  if (value === true || value === 1 || value === "1" || value === "true" || value === "on" || value === "yes") {
    return true;
  }

  return false;
}

function normalizeItemInput(item, label) {
  const errors = [];
  const name = String(item && (item.name || item.item_name || "")).trim();
  const itemTypeId = Number(item && item.item_type_id);
  const stockAvailable = normalizeBoolean(item && item.stock_available);

  if (!name) {
    errors.push(`${label}.name is required`);
  }

  if (!Number.isInteger(itemTypeId) || itemTypeId <= 0) {
    errors.push(`${label}.item_type_id must be a valid number`);
  }

  return {
    errors,
    item: {
      name,
      item_type_id: itemTypeId,
      stock_available: stockAvailable
    }
  };
}

function validatePurchasePayload(body) {
  const errors = [];
  const purchaseDate = String(body.purchase_date || "").trim();
  const notes = body.notes ? String(body.notes).trim() : null;

  if (!isValidDate(purchaseDate)) {
    errors.push("purchase_date must be a valid date in YYYY-MM-DD format");
  }

  if (!Array.isArray(body.items) || body.items.length === 0) {
    errors.push("items must contain at least one item");
  }

  const normalizedItems = [];

  if (Array.isArray(body.items)) {
    body.items.forEach((item, index) => {
      const result = normalizeItemInput(item, `items[${index}]`);
      errors.push(...result.errors);
      normalizedItems.push(result.item);
    });
  }

  return {
    errors,
    data: {
      purchase_date: purchaseDate,
      notes,
      items: normalizedItems
    }
  };
}

function validateSingleItemPayload(body) {
  const errors = [];
  const purchaseDate = String(body.purchase_date || "").trim();
  const notes = body.notes ? String(body.notes).trim() : null;
  const result = normalizeItemInput(body, "item");

  if (!isValidDate(purchaseDate)) {
    errors.push("purchase_date must be a valid date in YYYY-MM-DD format");
  }

  errors.push(...result.errors);

  return {
    errors,
    data: {
      purchase_date: purchaseDate,
      notes,
      item: result.item
    }
  };
}

async function createPurchaseWithItems(data) {
  if (isPostgres()) {
    const client = await getPgPool().connect();

    try {
      await client.query("BEGIN");

      const purchaseResult = await client.query(
        "INSERT INTO purchases (purchase_date, notes) VALUES ($1, $2) RETURNING id",
        [data.purchase_date, data.notes]
      );

      const purchaseId = purchaseResult.rows[0].id;

      for (const item of data.items) {
        await client.query(
          "INSERT INTO items (purchase_id, name, item_type_id, stock_available) VALUES ($1, $2, $3, $4)",
          [purchaseId, item.name, item.item_type_id, item.stock_available]
        );
      }

      await client.query("COMMIT");
      return purchaseId;
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  }

  const connection = await getMysqlPool().getConnection();

  try {
    await connection.beginTransaction();

    const [purchaseResult] = await connection.execute(
      "INSERT INTO purchases (purchase_date, notes) VALUES (?, ?)",
      [data.purchase_date, data.notes]
    );

    const purchaseId = purchaseResult.insertId;

    for (const item of data.items) {
      await connection.execute(
        "INSERT INTO items (purchase_id, name, item_type_id, stock_available) VALUES (?, ?, ?, ?)",
        [purchaseId, item.name, item.item_type_id, item.stock_available]
      );
    }

    await connection.commit();
    return purchaseId;
  } catch (error) {
    await connection.rollback();
    throw error;
  } finally {
    connection.release();
  }
}

async function getItems(whereMysql = "", wherePostgres = "", params = []) {
  const mysqlSql = `
    SELECT
      i.id,
      i.purchase_id,
      i.name AS item_name,
      i.item_type_id,
      it.type_name AS item_type,
      DATE_FORMAT(p.purchase_date, '%Y-%m-%d') AS purchase_date,
      i.stock_available,
      CASE
        WHEN i.stock_available = 1 THEN 'Available'
        ELSE 'Not Available'
      END AS stock_status,
      i.created_at,
      i.updated_at
    FROM items i
    JOIN item_types it ON i.item_type_id = it.id
    JOIN purchases p ON i.purchase_id = p.id
    ${whereMysql}
    ORDER BY i.id DESC
  `;

  const postgresSql = `
    SELECT
      i.id,
      i.purchase_id,
      i.name AS item_name,
      i.item_type_id,
      it.type_name AS item_type,
      TO_CHAR(p.purchase_date, 'YYYY-MM-DD') AS purchase_date,
      i.stock_available,
      CASE
        WHEN i.stock_available = TRUE THEN 'Available'
        ELSE 'Not Available'
      END AS stock_status,
      i.created_at,
      i.updated_at
    FROM items i
    JOIN item_types it ON i.item_type_id = it.id
    JOIN purchases p ON i.purchase_id = p.id
    ${wherePostgres}
    ORDER BY i.id DESC
  `;

  const rows = await dbQuery(mysqlSql, postgresSql, params);

  return rows.map((row) => ({
    ...row,
    stock_available: Boolean(row.stock_available)
  }));
}

async function getItemById(id) {
  const rows = await getItems("WHERE i.id = ?", "WHERE i.id = $1", [id]);
  return rows[0] || null;
}

async function getItemsByPurchaseId(id) {
  return getItems("WHERE p.id = ?", "WHERE p.id = $1", [id]);
}

async function createItemType(typeName) {
  if (isPostgres()) {
    const result = await getPgPool().query(
      "INSERT INTO item_types (type_name) VALUES ($1) RETURNING id, type_name, created_at",
      [typeName]
    );

    return result.rows[0];
  }

  const [result] = await getMysqlPool().execute(
    "INSERT INTO item_types (type_name) VALUES (?)",
    [typeName]
  );

  const rows = await dbQuery(
    "SELECT id, type_name, created_at FROM item_types WHERE id = ?",
    "SELECT id, type_name, created_at FROM item_types WHERE id = $1",
    [result.insertId]
  );

  return rows[0];
}

async function updateItem(id, data) {
  const existing = await getItemById(id);

  if (!existing) {
    return null;
  }

  if (isPostgres()) {
    const client = await getPgPool().connect();

    try {
      await client.query("BEGIN");

      await client.query(
        "UPDATE purchases SET purchase_date = $1, notes = COALESCE($2, notes) WHERE id = $3",
        [data.purchase_date, data.notes, existing.purchase_id]
      );

      await client.query(
        "UPDATE items SET name = $1, item_type_id = $2, stock_available = $3, updated_at = NOW() WHERE id = $4",
        [data.item.name, data.item.item_type_id, data.item.stock_available, id]
      );

      await client.query("COMMIT");
    } catch (error) {
      await client.query("ROLLBACK");
      throw error;
    } finally {
      client.release();
    }
  } else {
    const connection = await getMysqlPool().getConnection();

    try {
      await connection.beginTransaction();

      await connection.execute(
        "UPDATE purchases SET purchase_date = ?, notes = COALESCE(?, notes) WHERE id = ?",
        [data.purchase_date, data.notes, existing.purchase_id]
      );

      await connection.execute(
        "UPDATE items SET name = ?, item_type_id = ?, stock_available = ?, updated_at = CURRENT_TIMESTAMP WHERE id = ?",
        [data.item.name, data.item.item_type_id, data.item.stock_available, id]
      );

      await connection.commit();
    } catch (error) {
      await connection.rollback();
      throw error;
    } finally {
      connection.release();
    }
  }

  return getItemById(id);
}

async function deleteItem(id) {
  const existing = await getItemById(id);

  if (!existing) {
    return null;
  }

  if (isPostgres()) {
    await getPgPool().query("DELETE FROM items WHERE id = $1", [id]);
  } else {
    await getMysqlPool().execute("DELETE FROM items WHERE id = ?", [id]);
  }

  return existing;
}

function handleDbError(error, res) {
  if (error.code === "23505" || error.code === "ER_DUP_ENTRY") {
    res.status(409).json({
      success: false,
      message: "Duplicate value already exists"
    });
    return true;
  }

  if (error.code === "23503" || error.code === "ER_NO_REFERENCED_ROW_2") {
    res.status(400).json({
      success: false,
      message: "Invalid item type or purchase reference"
    });
    return true;
  }

  return false;
}

app.get("/", (req, res) => {
  res.json({
    success: true,
    message: "Assignment backend is running",
    database: isPostgres() ? "postgres" : "mysql"
  });
});

app.get("/api/health", asyncHandler(async (req, res) => {
  const rows = await dbQuery("SELECT 1 AS ok", "SELECT 1 AS ok");

  res.json({
    success: true,
    message: "Backend and database are working",
    database: isPostgres() ? "postgres" : "mysql",
    result: rows[0]
  });
}));

app.get("/api/item-types", asyncHandler(async (req, res) => {
  const rows = await dbQuery(
    "SELECT id, type_name, created_at FROM item_types ORDER BY type_name ASC",
    "SELECT id, type_name, created_at FROM item_types ORDER BY type_name ASC"
  );

  res.json({
    success: true,
    data: rows
  });
}));

app.post("/api/item-types", asyncHandler(async (req, res) => {
  const typeName = String(req.body.type_name || "").trim();

  if (!typeName) {
    return res.status(400).json({
      success: false,
      message: "type_name is required"
    });
  }

  const itemType = await createItemType(typeName);

  res.status(201).json({
    success: true,
    message: "Item type created successfully",
    data: itemType
  });
}));

app.get("/api/items/stock-summary", asyncHandler(async (req, res) => {
  const rows = await dbQuery(
    `
      SELECT
        CASE
          WHEN stock_available = 1 THEN 'Available'
          ELSE 'Not Available'
        END AS stock_status,
        COUNT(*) AS total
      FROM items
      GROUP BY stock_available
    `,
    `
      SELECT
        CASE
          WHEN stock_available = TRUE THEN 'Available'
          ELSE 'Not Available'
        END AS stock_status,
        COUNT(*)::INT AS total
      FROM items
      GROUP BY stock_available
    `
  );

  res.json({
    success: true,
    data: rows
  });
}));

app.get("/api/items", asyncHandler(async (req, res) => {
  const rows = await getItems();

  res.json({
    success: true,
    data: rows
  });
}));

app.get("/api/items/:id", asyncHandler(async (req, res) => {
  const id = parseId(req.params.id);

  if (!id) {
    return res.status(400).json({
      success: false,
      message: "Invalid item id"
    });
  }

  const item = await getItemById(id);

  if (!item) {
    return res.status(404).json({
      success: false,
      message: "Item not found"
    });
  }

  res.json({
    success: true,
    data: item
  });
}));

app.get("/api/purchases/:id/items", asyncHandler(async (req, res) => {
  const id = parseId(req.params.id);

  if (!id) {
    return res.status(400).json({
      success: false,
      message: "Invalid purchase id"
    });
  }

  const items = await getItemsByPurchaseId(id);

  res.json({
    success: true,
    data: items
  });
}));

app.post("/api/purchases", asyncHandler(async (req, res) => {
  const result = validatePurchasePayload(req.body);

  if (result.errors.length > 0) {
    return res.status(400).json({
      success: false,
      message: "Validation failed",
      errors: result.errors
    });
  }

  const purchaseId = await createPurchaseWithItems(result.data);
  const items = await getItemsByPurchaseId(purchaseId);

  res.status(201).json({
    success: true,
    message: "Purchase and items created successfully",
    purchase_id: purchaseId,
    data: items
  });
}));

app.post("/api/items", asyncHandler(async (req, res) => {
  const result = validateSingleItemPayload(req.body);

  if (result.errors.length > 0) {
    return res.status(400).json({
      success: false,
      message: "Validation failed",
      errors: result.errors
    });
  }

  const purchaseId = await createPurchaseWithItems({
    purchase_date: result.data.purchase_date,
    notes: result.data.notes,
    items: [result.data.item]
  });

  const items = await getItemsByPurchaseId(purchaseId);

  res.status(201).json({
    success: true,
    message: "Item created successfully",
    data: items[0]
  });
}));

app.put("/api/items/:id", asyncHandler(async (req, res) => {
  const id = parseId(req.params.id);

  if (!id) {
    return res.status(400).json({
      success: false,
      message: "Invalid item id"
    });
  }

  const result = validateSingleItemPayload(req.body);

  if (result.errors.length > 0) {
    return res.status(400).json({
      success: false,
      message: "Validation failed",
      errors: result.errors
    });
  }

  const updatedItem = await updateItem(id, result.data);

  if (!updatedItem) {
    return res.status(404).json({
      success: false,
      message: "Item not found"
    });
  }

  res.json({
    success: true,
    message: "Item updated successfully",
    data: updatedItem
  });
}));

app.delete("/api/items/:id", asyncHandler(async (req, res) => {
  const id = parseId(req.params.id);

  if (!id) {
    return res.status(400).json({
      success: false,
      message: "Invalid item id"
    });
  }

  const deletedItem = await deleteItem(id);

  if (!deletedItem) {
    return res.status(404).json({
      success: false,
      message: "Item not found"
    });
  }

  res.json({
    success: true,
    message: "Item deleted successfully",
    data: deletedItem
  });
}));

app.use((req, res) => {
  res.status(404).json({
    success: false,
    message: "Route not found"
  });
});

app.use((error, req, res, next) => {
  if (handleDbError(error, res)) {
    return;
  }

  if (error.message === "This origin is not allowed by CORS") {
    return res.status(403).json({
      success: false,
      message: error.message
    });
  }

  res.status(500).json({
    success: false,
    message: "Internal server error",
    error: process.env.NODE_ENV === "production" ? undefined : error.message
  });
});

if (require.main === module) {
  app.listen(PORT, () => {
    console.log(`Server running on port ${PORT}`);
  });
}

module.exports = app;