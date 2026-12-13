
const mysql = require("mysql2/promise");

module.exports = async function handler(req, res) {
  res.setHeader('Cache-Control', 'no-store, max-age=0');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  let connection;

  if (req.method !== "GET" && req.method !== "DELETE") {
    res.setHeader("Allow", "GET, DELETE");
    return res.status(405).json({
      success: false,
      message: "Method not allowed"
    });
  }

  // Token hanya diperlukan untuk DELETE
  if (req.method === "DELETE") {
    const expectedToken = process.env.MFC_RESET_TOKEN;
    const authHeader = req.headers.authorization || "";
    const suppliedToken = authHeader.startsWith("Bearer ")
      ? authHeader.slice(7)
      : "";

    if (!expectedToken) {
      return res.status(503).json({
        success: false,
        message: "MFC_RESET_TOKEN belum diatur"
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
    const requiredEnv = [
      "DB_HOST",
      "DB_USER",
      "DB_PASSWORD",
      "DB_NAME"
    ];

    const missingEnv = requiredEnv.filter(
      key => !process.env[key]
    );

    if (missingEnv.length) {
      return res.status(500).json({
        success: false,
        message: "Konfigurasi database belum lengkap",
        missing: missingEnv
      });
    }

    connection = await mysql.createConnection({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: { rejectUnauthorized: true },
      connectTimeout: 10000
    });

    await connection.query("SET time_zone = '+07:00'");

    // DELETE: hapus seluruh histori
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

    const parseInteger = (value, fallback) => {
      if (value === undefined || value === "") return fallback;
      const parsed = Number(value);
      return Number.isSafeInteger(parsed) ? parsed : NaN;
    };

    const limitValue = parseInteger(req.query.limit, 100);
    const offsetValue = parseInteger(req.query.offset, 0);
    const afterIdValue = parseInteger(req.query.afterId, null);

    if (
      !Number.isSafeInteger(limitValue) ||
      limitValue < 1 ||
      !Number.isSafeInteger(offsetValue) ||
      offsetValue < 0 ||
      (afterIdValue !== null && (
        !Number.isSafeInteger(afterIdValue) ||
        afterIdValue < 0
      ))
    ) {
      return res.status(400).json({
        success: false,
        message: "Parameter pagination tidak valid"
      });
    }

    const limit = Math.min(limitValue, 1000);

    // Incremental Sync: hanya data setelah history_id terakhir
    if (afterIdValue !== null) {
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
        WHERE history_id > ?
        ORDER BY history_id ASC
        LIMIT ${limit}`,
        [afterIdValue]
      );

      return res.status(200).json({
        success: true,
        message: "Incremental history retrieved successfully",
        syncMode: "incremental",
        afterId: afterIdValue,
        limit,
        returned: rows.length,
        hasMore: rows.length === limit,
        data: rows
      });
    }

    // Full Sync: pagination limit + offset
    const conditions = [];
    const params = [];

    const validateDate = value => {
      if (
        typeof value !== "string" ||
        !/^\d{4}-\d{2}-\d{2}( \d{2}:\d{2}:\d{2})?$/.test(value)
      ) return false;

      const [year, month, day] = value.slice(0, 10)
        .split("-").map(Number);

      const date = new Date(Date.UTC(year, month - 1, day));

      return (
        date.getUTCFullYear() === year &&
        date.getUTCMonth() === month - 1 &&
        date.getUTCDate() === day
      );
    };

    if (req.query.from) {
      if (!validateDate(req.query.from)) {
        return res.status(400).json({
          success: false,
          message: "Format tanggal from tidak valid"
        });
      }
      conditions.push("measured_at >= ?");
      params.push(req.query.from);
    }

    if (req.query.to) {
      if (!validateDate(req.query.to)) {
        return res.status(400).json({
          success: false,
          message: "Format tanggal to tidak valid"
        });
      }
      conditions.push("measured_at <= ?");
      params.push(req.query.to);
    }

    const whereClause = conditions.length
      ? `WHERE ${conditions.join(" AND ")}`
      : "";

    const [countRows] = await connection.execute(
      `SELECT COUNT(*) AS total
       FROM mfc_history ${whereClause}`,
      params
    );

    const total = Number(countRows[0]?.total || 0);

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
      ORDER BY history_id ASC
      LIMIT ${limit} OFFSET ${offsetValue}`,
      params
    );

    return res.status(200).json({
      success: true,
      message: "History retrieved successfully",
      syncMode: "full",
      total,
      limit,
      offset: offsetValue,
      returned: rows.length,
      hasMore: offsetValue + rows.length < total,
      data: rows
    });

  } catch (error) {
    console.error("MFC HISTORY ERROR:", error);

    return res.status(500).json({
      success: false,
      message: "Gagal mengambil atau menghapus histori"
    });

  } finally {
    if (connection) {
      try {
        await connection.end();
      } catch (error) {
        console.error("MFC DB CLOSE ERROR:", error);
      }
    }
  }
};
