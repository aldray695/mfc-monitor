
const mysql = require("mysql2/promise");

module.exports = async function handler(req, res) {
  let connection;

  if (req.method !== "GET" && req.method !== "DELETE" && req.method !== "POST") {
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


    // POST: simpan satu sampel pengukuran dari ESP32/MQTT ke TiDB.
    // GET dan DELETE tetap menggunakan alur aslinya.
    if (req.method === "POST") {
      const body = req.body && typeof req.body === "object" ? req.body : {};

      const validSqlDateTime = value => {
        if (typeof value !== "string" ||
            !/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(value)) {
          return false;
        }
        const [datePart, timePart] = value.split(" ");
        const [year, month, day] = datePart.split("-").map(Number);
        const [hour, minute, second] = timePart.split(":").map(Number);
        const date = new Date(Date.UTC(year, month - 1, day));
        return date.getUTCFullYear() === year &&
          date.getUTCMonth() === month - 1 &&
          date.getUTCDate() === day &&
          hour >= 0 && hour <= 23 &&
          minute >= 0 && minute <= 59 &&
          second >= 0 && second <= 59;
      };

      const measuredAt = body.measured_at;
      const receivedAt = body.received_at || null;

      if (!validSqlDateTime(measuredAt)) {
        return res.status(400).json({
          success: false,
          message: "measured_at wajib berformat YYYY-MM-DD HH:mm:ss"
        });
      }
      if (receivedAt && !validSqlDateTime(receivedAt)) {
        return res.status(400).json({
          success: false,
          message: "received_at wajib berformat YYYY-MM-DD HH:mm:ss"
        });
      }

      const channelList = Array.isArray(body.channels) ? body.channels : [];
      const toNullableNumber = (value, field) => {
        if (value === null || value === undefined || value === "") return null;
        const number = Number(value);
        if (!Number.isFinite(number)) {
          throw new Error(`${field} harus berupa angka atau null`);
        }
        return number;
      };

      const values = {};
      try {
        for (let ch = 1; ch <= 4; ch++) {
          const item = channelList.find(entry => Number(entry.channel) === ch);
          const voltageInput = body[`ch${ch}_voltage_mv`] !== undefined
            ? body[`ch${ch}_voltage_mv`]
            : item?.voltage_mV ?? item?.voltage_mv ?? item?.voltage ?? null;
          const currentInput = body[`ch${ch}_current_ma`] !== undefined
            ? body[`ch${ch}_current_ma`]
            : item?.current_mA ?? item?.current_ma ?? item?.current ?? null;

          values[`ch${ch}_voltage_mv`] = toNullableNumber(voltageInput, `Tegangan CH${ch}`);
          values[`ch${ch}_current_ma`] = toNullableNumber(currentInput, `Arus CH${ch}`);

          // Setiap paket pengukuran harus memiliki tegangan untuk keempat kanal.
          if (values[`ch${ch}_voltage_mv`] === null) {
            return res.status(400).json({
              success: false,
              message: `Tegangan CH${ch} wajib berupa angka`
            });
          }
        }
      } catch (validationError) {
        return res.status(400).json({
          success: false,
          message: validationError.message
        });
      }

      const messageId = body.message_id === undefined || body.message_id === null ||
        body.message_id === "" ? null : String(body.message_id).slice(0, 191);
      const status = typeof body.status === "string" && body.status.trim()
        ? body.status.trim().slice(0, 32)
        : "valid";

      // Cegah duplikasi jika browser mengulang request yang sama setelah timeout.
      if (messageId !== null) {
        const [existingRows] = await connection.execute(
          "SELECT history_id FROM mfc_history WHERE message_id = ? LIMIT 1",
          [messageId]
        );
        if (existingRows.length) {
          return res.status(200).json({
            success: true,
            inserted: false,
            duplicate: true,
            history_id: Number(existingRows[0].history_id),
            message_id: messageId,
            message: "Data dengan message_id tersebut sudah tersimpan"
          });
        }
      }

      const [insertResult] = await connection.execute(
        `INSERT INTO mfc_history (
          message_id, measured_at, received_at,
          ch1_voltage_mv, ch1_current_ma,
          ch2_voltage_mv, ch2_current_ma,
          ch3_voltage_mv, ch3_current_ma,
          ch4_voltage_mv, ch4_current_ma, status
        ) VALUES (?, ?, COALESCE(?, NOW()),
          ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        [
          messageId, measuredAt, receivedAt,
          values.ch1_voltage_mv, values.ch1_current_ma,
          values.ch2_voltage_mv, values.ch2_current_ma,
          values.ch3_voltage_mv, values.ch3_current_ma,
          values.ch4_voltage_mv, values.ch4_current_ma,
          status
        ]
      );

      return res.status(201).json({
        success: true,
        inserted: true,
        history_id: Number(insertResult.insertId || 0),
        message_id: messageId,
        message: "Data historis berhasil disimpan ke TiDB"
      });
    }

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

    // Ringkasan data paling baru untuk inisialisasi rentang Historis.
    // DATETIME tetap dibaca sebagai waktu dinding WIB; tidak ada konversi zona di SQL.
    if (req.method === "GET" && String(req.query.latest || "") === "1") {
      const [latestRows] = await connection.execute(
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
        ORDER BY measured_at DESC, history_id DESC
        LIMIT 1`
      );

      const [cursorRows] = await connection.execute(
        "SELECT COALESCE(MAX(history_id), 0) AS latest_history_id FROM mfc_history"
      );

      return res.status(200).json({
        success: true,
        mode: "latest",
        latest_history_id: Number(cursorRows[0]?.latest_history_id || 0),
        returned: latestRows.length,
        data: latestRows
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
      message: "Gagal menyimpan, mengambil, atau menghapus histori"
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
