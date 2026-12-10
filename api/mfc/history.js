
const mysql = require("mysql2/promise");

module.exports = async function handler(req, res) {
  let connection;

  // Hanya menerima GET dan DELETE
  if (req.method !== "GET" && req.method !== "DELETE") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed"
    });
  }

  // Autentikasi khusus untuk DELETE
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
    // Validasi environment database
    const requiredEnv = [
      "DB_HOST",
      "DB_USER",
      "DB_PASSWORD",
      "DB_NAME"
    ];

    const missingEnv = requiredEnv.filter(
      key => !process.env[key]
    );

    if (missingEnv.length > 0) {
      return res.status(500).json({
        success: false,
        message: "Konfigurasi database belum lengkap",
        missing: missingEnv
      });
    }

    // Koneksi TiDB
    connection = await mysql.createConnection({
      host: process.env.DB_HOST,
      port: Number(process.env.DB_PORT || 4000),
      user: process.env.DB_USER,
      password: process.env.DB_PASSWORD,
      database: process.env.DB_NAME,
      ssl: {
        rejectUnauthorized: true
      },
      connectTimeout: 10000
    });

    await connection.query("SET time_zone = '+07:00'");

    // RESET: hapus seluruh histori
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

    // GET: validasi pagination
    const parseInteger = (value, fallback) => {
      if (value === undefined || value === "") {
        return fallback;
      }

      const parsed = Number(value);

      return Number.isSafeInteger(parsed)
        ? parsed
        : NaN;
    };

    const limitValue = parseInteger(req.query.limit, 100);
    const offsetValue = parseInteger(req.query.offset, 0);

    if (
      !Number.isSafeInteger(limitValue) ||
      limitValue < 1 ||
      !Number.isSafeInteger(offsetValue) ||
      offsetValue < 0
    ) {
      return res.status(400).json({
        success: false,
        message: "Parameter limit atau offset tidak valid"
      });
    }

    const limit = Math.min(limitValue, 1000);
    const offset = offsetValue;

    // Filter tanggal opsional
    const conditions = [];
    const params = [];

    const validateDate = value => {
      if (
        typeof value !== "string" ||
        !/^\d{4}-\d{2}-\d{2}( \d{2}:\d{2}:\d{2})?$/.test(value)
      ) {
        return false;
      }

      const normalized = value.replace(" ", "T");
      const date = new Date(normalized);

      if (Number.isNaN(date.getTime())) {
        return false;
      }

      const datePart = value.slice(0, 10);
      const [year, month, day] = datePart.split("-").map(Number);
      const check = new Date(Date.UTC(year, month - 1, day));

      return (
        check.getUTCFullYear() === year &&
        check.getUTCMonth() === month - 1 &&
        check.getUTCDate() === day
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

    if (
      req.query.from &&
      req.query.to &&
      new Date(req.query.from.replace(" ", "T")).getTime() >
      new Date(req.query.to.replace(" ", "T")).getTime()
    ) {
      return res.status(400).json({
        success: false,
        message: "Tanggal from tidak boleh melewati tanggal to"
      });
    }

    const whereClause = conditions.length
      ? `WHERE ${conditions.join(" AND ")}`
      : "";

    // Hitung total histori
    const [countRows] = await connection.execute(
      `SELECT COUNT(*) AS total
       FROM mfc_history
       ${whereClause}`,
      params
    );

    const total = Number(countRows[0]?.total || 0);

    // Ambil data histori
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
      ORDER BY history_id ASC
      LIMIT ${limit} OFFSET ${offset}
    `;

    const [rows] = await connection.execute(sql, params);

    return res.status(200).json({
      success: true,
      message: "History retrieved successfully",
      syncMode: "full",
      total,
      limit,
      offset,
      returned: rows.length,
      hasMore: offset + rows.length < total,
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
      } catch (closeError) {
        console.error("MFC DB CLOSE ERROR:", closeError);
      }
    }
  }
};
