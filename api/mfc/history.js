
const mysql = require("mysql2/promise");

export default async function handler(req, res) {
  let connection;

  if (!["GET", "DELETE"].includes(req.method)) {
    return res.status(405).json({
      success: false,
      message: "Method not allowed"
    });
  }

  // Validasi token reset
  if (req.method === "DELETE") {
    const expectedToken = process.env.MFC_RESET_TOKEN;
    const authHeader = req.headers.authorization || "";

    const suppliedToken = authHeader.startsWith("Bearer ")
      ? authHeader.slice(7)
      : "";

    if (!expectedToken) {
      return res.status(503).json({
        success: false,
        message: "MFC_RESET_TOKEN belum diatur di Vercel"
      });
    }

    if (!suppliedToken || suppliedToken !== expectedToken) {
      return res.status(401).json({
        success: false,
        message: "Token reset tidak valid"
      });
    }
  }

  try {
    connection = await mysql.createConnection({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: {
        rejectUnauthorized: true
      }
    });

    await connection.query("SET time_zone = '+07:00'");

    // Hapus seluruh histori TiDB
    if (req.method === "DELETE") {
      const [result] = await connection.execute(
        "DELETE FROM mfc_history"
      );

      return res.status(200).json({
        success: true,
        message: "Seluruh histori berhasil dihapus",
        deleted: Number(result.affectedRows || 0)
      });
    }

    // Pagination
    const requestedLimit = Number.parseInt(req.query.limit, 10);
    const limit = Number.isInteger(requestedLimit)
      ? Math.min(Math.max(requestedLimit, 1), 1000)
      : 100;

    const requestedOffset = Number.parseInt(req.query.offset, 10);
    const offset = Number.isInteger(requestedOffset)
      ? Math.max(requestedOffset, 0)
      : 0;

    const requestedAfterId = Number.parseInt(req.query.afterId, 10);
    const afterId = Number.isInteger(requestedAfterId)
      ? Math.max(requestedAfterId, 0)
      : 0;

    // Filter
    const conditions = [];
    const params = [];

    if (req.query.from) {
      conditions.push("measured_at >= ?");
      params.push(req.query.from);
    }

    if (req.query.to) {
      conditions.push("measured_at <= ?");
      params.push(req.query.to);
    }

    if (afterId > 0) {
      conditions.push("history_id > ?");
      params.push(afterId);
    }

    const whereClause = conditions.length
      ? `WHERE ${conditions.join(" AND ")}`
      : "";

    // Hitung total record
    const [countRows] = await connection.execute(
      `SELECT COUNT(*) AS total
       FROM mfc_history
       ${whereClause}`,
      params
    );

    const total = Number(countRows[0]?.total || 0);

    // Ambil data
    const sql = `
      SELECT
        history_id,
        message_id,
        measured_at,
        received_at,
        ch1_voltage_mv,
        ch1_current_ma,
        ch2_voltage_mv,
        ch2_current_ma,
        ch3_voltage_mv,
        ch3_current_ma,
        ch4_voltage_mv,
        ch4_current_ma,
        status
      FROM mfc_history
      ${whereClause}
      ORDER BY measured_at DESC, history_id DESC
      LIMIT ${limit} OFFSET ${offset}
    `;

    const [rows] = await connection.execute(sql, params);

    return res.status(200).json({
      success: true,
      message: "History retrieved successfully",
      total,
      limit,
      offset,
      afterId,
      data: rows
    });

  } catch (error) {
    console.error("MFC HISTORY ERROR:", error);

    return res.status(500).json({
      success: false,
      message: "Failed to retrieve history",
      error: error.message
    });

  } finally {
    if (connection) {
      await connection.end();
    }
  }
}
