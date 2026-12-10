
const mysql = require("mysql2/promise");
const crypto = require("crypto");

// =====================================================
// 1. KONVERSI TIMESTAMP KE DATETIME WIB
// =====================================================
function toWIBDateTime(timestamp) {
  let date;

  if (timestamp === undefined || timestamp === null || timestamp === "") {
    date = new Date();
  } else if (
    typeof timestamp === "number" ||
    !Number.isNaN(Number(timestamp))
  ) {
    const ts = Number(timestamp);
    date = new Date(ts < 1000000000000 ? ts * 1000 : ts);
  } else {
    let timeString = String(timestamp).trim();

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

  return `${values.year}-${values.month}-${values.day} ${values.hour}:${values.minute}:${values.second}`;
}

// =====================================================
// 2. API INGEST
// =====================================================
export default async function handler(req, res) {

  // Hanya menerima POST
  if (req.method !== "POST") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed",
    });
  }

  // ===================================================
  // 3. VALIDASI TOKEN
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
    // 4. MEMBACA PAYLOAD
    // =================================================
    let data = req.body;

    if (typeof data === "string") {
      try {
        data = JSON.parse(data);
      } catch (error) {
        console.error("JSON PARSE ERROR:", error.message);

        return res.status(400).json({
          success: false,
          message: "Invalid JSON payload",
        });
      }
    }

    // =================================================
    // 5. DIAGNOSTIK PAYLOAD
    // =================================================
    console.log("========== MFC PAYLOAD DIAGNOSTIC ==========");

    console.log({
      payloadType: typeof data,
      payloadKeys:
        data && typeof data === "object"
          ? Object.keys(data)
          : [],
      channelsIsArray: Array.isArray(data?.channels),
      channelsLength: data?.channels?.length,
      channelFields: Array.isArray(data?.channels)
        ? data.channels.map((item) => ({
            channel: item?.channel,
            fields:
              item && typeof item === "object"
                ? Object.keys(item)
                : [],
          }))
        : null,
    });

    console.log("============================================");

    // =================================================
    // 6. VALIDASI STRUKTUR PAYLOAD
    // =================================================
    if (!data || !Array.isArray(data.channels)) {
      console.error("VALIDATION ERROR: channels array not found");

      return res.status(400).json({
        success: false,
        message: "Payload must contain a channels array",
        received_keys:
          data && typeof data === "object"
            ? Object.keys(data)
            : [],
      });
    }

    if (data.channels.length !== 4) {
      console.error(
        "VALIDATION ERROR: Expected 4 channels, received:",
        data.channels.length
      );

      return res.status(400).json({
        success: false,
        message: "Payload must contain exactly 4 channels",
        received_channels: data.channels.length,
      });
    }

    // =================================================
    // 7. VALIDASI DATA SETIAP CHANNEL
    // =================================================
    const measuredAt = toWIBDateTime(data.timestamp);

    const channelMap = new Map();

    for (const item of data.channels) {

      if (!item || typeof item !== "object") {
        console.error("INVALID CHANNEL OBJECT:", item);

        return res.status(400).json({
          success: false,
          message: "Invalid channel object",
        });
      }

      const channel = Number(item.channel);

      const voltage =
        item.voltage_mV === undefined ||
        item.voltage_mV === null ||
        item.voltage_mV === ""
          ? NaN
          : Number(item.voltage_mV);

      const current =
        item.current_mA === undefined ||
        item.current_mA === null ||
        item.current_mA === ""
          ? null
          : Number(item.current_mA);

      if (
        !Number.isInteger(channel) ||
        channel < 1 ||
        channel > 4
      ) {
        console.error("INVALID CHANNEL NUMBER:", item.channel);

        return res.status(400).json({
          success: false,
          message: "Channel must be between 1 and 4",
          received_channel: item.channel,
        });
      }

      if (!Number.isFinite(voltage)) {
        console.error("INVALID VOLTAGE:", {
          channel,
          value: item.voltage_mV,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid voltage_mV",
          channel,
          received_voltage: item.voltage_mV,
        });
      }

      if (current !== null && !Number.isFinite(current)) {
        console.error("INVALID CURRENT:", {
          channel,
          value: item.current_mA,
        });

        return res.status(400).json({
          success: false,
          message: "Invalid current_mA",
          channel,
          received_current: item.current_mA,
        });
      }

      if (channelMap.has(channel)) {
        console.error("DUPLICATE CHANNEL:", channel);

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
    // 8. MEMASTIKAN CH1 - CH4 LENGKAP
    // =================================================
    for (let channel = 1; channel <= 4; channel++) {
      if (!channelMap.has(channel)) {
        console.error("MISSING CHANNEL:", channel);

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
    // 9. MEMBUAT MESSAGE ID
    // =================================================
    const uniqueData = JSON.stringify({
      timestamp: data.timestamp ?? measuredAt,
      channels: [ch1, ch2, ch3, ch4],
    });

    const messageId = crypto
      .createHash("sha256")
      .update(uniqueData)
      .digest("hex")
      .slice(0, 32);

    // =================================================
    // 10. KONEKSI KE TIDB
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

    await connection.query("SET time_zone = '+07:00'");

    console.log("TIDB CONNECTION SUCCESS");

    // =================================================
    // 11. SIMPAN SATU PAYLOAD KE MFC_HISTORY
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
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'valid')`,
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
    // 12. HASIL PENYIMPANAN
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
      message_id: messageId,
      measured_at: measuredAt,
      saved,
    });

  } catch (error) {

    // =================================================
    // 13. PENANGANAN ERROR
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
    // 14. TUTUP KONEKSI DATABASE
    // =================================================
    if (connection) {
      try {
        await connection.end();
      } catch (closeError) {
        console.error(
          "DATABASE CONNECTION CLOSE ERROR:",
          closeError.message
        );
      }
    }
  }
}
