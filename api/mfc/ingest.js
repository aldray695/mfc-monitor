
const mysql = require("mysql2/promise");
const crypto = require("crypto");

// =====================================================
// 1. KONVERSI TIMESTAMP KE DATETIME WIB
// =====================================================
function toWIBDateTime(timestamp) {
  let date;

  if (
    timestamp === undefined ||
    timestamp === null ||
    timestamp === ""
  ) {
    date = new Date();
  } else if (
    typeof timestamp === "number" ||
    !Number.isNaN(Number(timestamp))
  ) {
    const ts = Number(timestamp);
    date = new Date(
      ts < 1000000000000 ? ts * 1000 : ts
    );
  } else {
    let timeString = String(timestamp).trim();

    // Timestamp tanpa zona waktu dianggap WIB.
    if (
      !timeString.endsWith("Z") &&
      !/[+-]\d{2}:?\d{2}$/.test(timeString)
    ) {
      timeString += "+07:00";
    }

    date = new Date(timeString);
  }

  if (Number.isNaN(date.getTime())) {
    throw new Error("Invalid timestamp");
  }

  const parts = new Intl.DateTimeFormat("en-GB", {
    timeZone: "Asia/Jakarta",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
    hourCycle: "h23",
  }).formatToParts(date);

  const values = {};

  for (const part of parts) {
    values[part.type] = part.value;
  }

  return (
    `${values.year}-${values.month}-${values.day} ` +
    `${values.hour}:${values.minute}:${values.second}`
  );
}

// =====================================================
// 2. MEMBACA NILAI DARI BEBERAPA NAMA FIELD
// =====================================================
function getFirstValue(item, fields) {
  for (const field of fields) {
    if (
      item[field] !== undefined &&
      item[field] !== null &&
      item[field] !== ""
    ) {
      return item[field];
    }
  }

  return null;
}

// =====================================================
// 3. API HANDLER
// =====================================================
export default async function handler(req, res) {

  // Hanya menerima POST.
  if (req.method !== "POST") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed",
    });
  }

  // ===================================================
  // 4. VALIDASI WEBHOOK SECRET
  // ===================================================
  const secret = process.env.WEBHOOK_SECRET;
  const token = req.headers.authorization;

  if (!secret || token !== `Bearer ${secret}`) {
    console.error("AUTHENTICATION FAILED");

    return res.status(401).json({
      success: false,
      message: "Unauthorized",
    });
  }

  let connection;

  try {

    // =================================================
    // 5. MEMBACA PAYLOAD
    // =================================================
    let data = req.body;

    if (typeof data === "string") {
      try {
        data = JSON.parse(data);
      } catch (error) {
        return res.status(400).json({
          success: false,
          message: "Invalid JSON payload",
        });
      }
    }

    if (!data || typeof data !== "object") {
      return res.status(400).json({
        success: false,
        message: "Invalid payload",
      });
    }

    // =================================================
    // 6. DIAGNOSTIK PAYLOAD
    // =================================================
    console.log("========== MFC PAYLOAD ==========");

    console.log({
      device: data.device,
      timestamp: data.timestamp,
      payloadKeys: Object.keys(data),
      channelsIsArray: Array.isArray(data.channels),
      channelsLength: data.channels?.length,
      channelFields: Array.isArray(data.channels)
        ? data.channels.map((item) => ({
            channel: item?.channel,
            fields:
              item && typeof item === "object"
                ? Object.keys(item)
                : [],
          }))
        : null,
    });

    console.log("=================================");

    // =================================================
    // 7. VALIDASI CHANNELS
    // =================================================
    if (!Array.isArray(data.channels)) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain a channels array",
        received_keys: Object.keys(data),
      });
    }

    if (data.channels.length !== 4) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain exactly 4 channels",
        received_channels: data.channels.length,
      });
    }

    // =================================================
    // 8. MEMPROSES DATA CH1 - CH4
    // =================================================
    const channelMap = new Map();

    for (const item of data.channels) {

      if (!item || typeof item !== "object") {
        return res.status(400).json({
          success: false,
          message: "Invalid channel object",
        });
      }

      const channel = Number(item.channel);

      // Menerima voltage atau voltage_mV.
      const voltageRaw = getFirstValue(item, [
        "voltage_mV",
        "voltage_mv",
        "voltage",
      ]);

      // Menerima current atau current_mA.
      const currentRaw = getFirstValue(item, [
        "current_mA",
        "current_ma",
        "current",
      ]);

      const voltage =
        voltageRaw === null
          ? NaN
          : Number(voltageRaw);

      const current =
        currentRaw === null
          ? null
          : Number(currentRaw);

      // Validasi nomor channel.
      if (
        !Number.isInteger(channel) ||
        channel < 1 ||
        channel > 4
      ) {
        console.error("INVALID CHANNEL:", item);

        return res.status(400).json({
          success: false,
          message: "Channel must be between 1 and 4",
          received_channel: item.channel,
        });
      }

      // Validasi tegangan.
      if (!Number.isFinite(voltage)) {
        console.error("INVALID VOLTAGE:", {
          channel,
          fields: Object.keys(item),
          value: voltageRaw,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid voltage value",
          channel,
          received_voltage: voltageRaw,
          available_fields: Object.keys(item),
        });
      }

      // Validasi arus jika tersedia.
      if (
        current !== null &&
        !Number.isFinite(current)
      ) {
        console.error("INVALID CURRENT:", {
          channel,
          value: currentRaw,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid current value",
          channel,
          received_current: currentRaw,
        });
      }

      // Cegah channel duplikat.
      if (channelMap.has(channel)) {
        return res.status(400).json({
          success: false,
          message: "Duplicate channel",
          channel,
        });
      }

      channelMap.set(channel, {
        voltage,
        current,
      });
    }

    // =================================================
    // 9. MEMASTIKAN SEMUA CHANNEL TERSEDIA
    // =================================================
    for (let channel = 1; channel <= 4; channel++) {
      if (!channelMap.has(channel)) {
        return res.status(400).json({
          success: false,
          message: `Missing channel ${channel}`,
        });
      }
    }

    const ch1 = channelMap.get(1);
    const ch2 = channelMap.get(2);
    const ch3 = channelMap.get(3);
    const ch4 = channelMap.get(4);

    // =================================================
    // 10. TIMESTAMP DAN MESSAGE ID
    // =================================================
    const measuredAt = toWIBDateTime(data.timestamp);

    const uniqueData = JSON.stringify({
      timestamp: data.timestamp ?? measuredAt,
      channels: [
        ch1,
        ch2,
        ch3,
        ch4,
      ],
    });

    const messageId = crypto
      .createHash("sha256")
      .update(uniqueData)
      .digest("hex")
      .slice(0, 32);

    // =================================================
    // 11. KONEKSI TIDB
    // =================================================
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

    await connection.query(
      "SET time_zone = '+07:00'"
    );

    console.log("TIDB CONNECTION SUCCESS");

    // =================================================
    // 12. INSERT KE MFC_HISTORY
    // =================================================
    const [result] = await connection.execute(
      `INSERT IGNORE INTO mfc_history (
        message_id,
        measured_at,
        ch1_voltage_mv,
        ch1_current_ma,
        ch2_voltage_mv,
        ch2_current_ma,
        ch3_voltage_mv,
        ch3_current_ma,
        ch4_voltage_mv,
        ch4_current_ma,
        status
      ) VALUES (
        ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'valid'
      )`,
      [
        messageId,
        measuredAt,

        ch1.voltage,
        ch1.current,

        ch2.voltage,
        ch2.current,

        ch3.voltage,
        ch3.current,

        ch4.voltage,
        ch4.current,
      ]
    );

    // =================================================
    // 13. HASIL PENYIMPANAN
    // =================================================
    const saved = result.affectedRows === 1;

    console.log("MFC HISTORY RESULT:", {
      messageId,
      measuredAt,
      saved,
      affectedRows: result.affectedRows,
    });

    return res.status(200).json({
      success: true,
      message: saved
        ? "4-channel data successfully saved to mfc_history"
        : "Duplicate data ignored",

      device: data.device || null,
      message_id: messageId,
      measured_at: measuredAt,
      saved,

      channels: {
        CH1: ch1,
        CH2: ch2,
        CH3: ch3,
        CH4: ch4,
      },
    });

  } catch (error) {

    // =================================================
    // 14. ERROR HANDLING
    // =================================================
    console.error("MFC INGEST ERROR:", {
      message: error.message,
      code: error.code,
      stack: error.stack,
    });

    return res.status(500).json({
      success: false,
      message: "Failed to save data",
      error: error.message,
      error_code: error.code || null,
    });

  } finally {

    // =================================================
    // 15. MENUTUP KONEKSI
    // =================================================
    if (connection) {
      try {
        await connection.end();
      } catch (closeError) {
        console.error(
          "DATABASE CLOSE ERROR:",
          closeError.message
        );
      }
    }
  }
}
