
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
    const limitValue = Number(req.query.limit || 100);
    const limit = Math.min(
      Math.max(
        Number.isInteger(limitValue) ? limitValue : 100,
        1
      ),
      1000
    );

    const from = req.query.from;
    const to = req.query.to;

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

    const [rows] = await connection.execute(
      `SELECT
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
      LIMIT ?`,
      [...params, limit]
    );

    return res.status(200).json({
      success: true,
      count: rows.length,
      data: rows,
    });

  } catch (error) {
    console.error("MFC HISTORY GET ERROR:", error);

    return res.status(500).json({
      success: false,
      message: "Failed to retrieve history",
      error: error.message,
    });

  } finally {
    if (connection) {
      try {
        await connection.end();
      } catch (error) {
        console.error("DATABASE CLOSE ERROR:", error.message);
      }
    }
  }
}
