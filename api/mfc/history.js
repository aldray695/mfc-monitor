
const mysql = require("mysql2/promise");

export default async function handler(req, res) {
  if (req.method !== "GET") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed",
    });
  }

  let connection;

  try {
    // Validasi pagination
    const requestedLimit = Number.parseInt(req.query.limit, 10);
    const requestedOffset = Number.parseInt(req.query.offset, 10);

    const limit = Number.isInteger(requestedLimit)
      ? Math.min(Math.max(requestedLimit, 1), 1000)
      : 100;

    const offset = Number.isInteger(requestedOffset)
      ? Math.max(requestedOffset, 0)
      : 0;

    const { from, to } = req.query;

    const conditions = [];
    const params = [];

    if (from) {
      conditions.push("measured_at >= ?");
      params.push(from);
    }

    if (to) {
      conditions.push("measured_at <= ?");
      params.push(to);
    }

    const whereClause = conditions.length
      ? `WHERE ${conditions.join(" AND ")}`
      : "";

    connection = await mysql.createConnection({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: {
        rejectUnauthorized: true,
      },
    });

    await connection.query("SET time_zone = '+07:00'");

    // Hitung seluruh data sesuai filter
    const countSql = `
      SELECT COUNT(*) AS total
      FROM mfc_history
      ${whereClause}
    `;

    const [countRows] = await connection.execute(
      countSql,
      params
    );

    const total = Number(countRows[0].total || 0);

    // LIMIT dan OFFSET menggunakan angka yang sudah divalidasi.
    // Tidak menggunakan placeholder untuk LIMIT.
    const historySql = `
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

    const [rows] = await connection.execute(
      historySql,
      params
    );

    return res.status(200).json({
      success: true,
      message: "History retrieved successfully",
      total,
      limit,
      offset,
      data: rows,
    });

  } catch (error) {
    console.error("MFC HISTORY ERROR:", error);

    return res.status(500).json({
      success: false,
      message: "Failed to retrieve history",
      error: error.message,
    });

  } finally {
    if (connection) {
      await connection.end();
    }
  }
}
