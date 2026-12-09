
const mysql = require("mysql2/promise");
const crypto = require("crypto");

// Mengubah waktu menjadi format DATETIME WIB.
function toWIBDateTime(timestamp) {
  let date;

  if (timestamp === undefined || timestamp === null) {
    date = new Date();
  } else if (
    typeof timestamp === "number" ||
    (String(timestamp).trim() !== "" &&
      !Number.isNaN(Number(timestamp)))
  ) {
    const ts = Number(timestamp);
    date = new Date(ts < 1000000000000 ? ts * 1000 : ts);
  } else {
    let timeString = String(timestamp).trim();

    // Jika tidak ada zona waktu, anggap waktu tersebut WIB.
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

  return `${values.year}-${values.month}-${values.day} ` +
    `${values.hour}:${values.minute}:${values.second}`;
}

export default async function handler(req, res) {
  if (req.method !== "POST") {
    return res.status(405).json({
      success: false,
      message: "Method not allowed",
    });
  }

  const token = req.headers.authorization;

  if (token !== `Bearer ${process.env.WEBHOOK_SECRET}`) {
    return res.status(401).json({
      success: false,
      message: "Unauthorized",
    });
  }

  let connection;

  try {
    let data = req.body;

    if (typeof data === "string") {
      data = JSON.parse(data);
    }

    if (!data || !Array.isArray(data.channels)) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain a channels array",
      });
    }

    if (data.channels.length !== 4) {
      return res.status(400).json({
        success: false,
        message: "Payload must contain exactly 4 channels",
      });
    }

    const measuredAt = toWIBDateTime(data.timestamp);

    // Susun data berdasarkan nomor kanal.
    const channelMap = new Map();

    for (const item of data.channels) {
      const channel = Number(item.channel);
      const voltage = Number(item.voltage_mV);

      const current =
        item.current_mA === undefined ||
        item.current_mA === null ||
        item.current_mA === ""
          ? null
          : Number(item.current_mA);

      if (
        !Number.isInteger(channel) ||
        channel < 1 ||
        channel > 4 ||
        !Number.isFinite(voltage) ||
        (current !== null && !Number.isFinite(current)) ||
        channelMap.has(channel)
      ) {
        return res.status(400).json({
          success: false,
          message: "Invalid or duplicate channel data",
          channel: item.channel,
        });
      }

      channelMap.set(channel, {
        voltage,
        current,
      });
    }

    // Pastikan CH1 sampai CH4 tersedia.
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

    // Satu ID untuk satu payload lengkap.
    const uniqueData = JSON.stringify({
      timestamp: data.timestamp ?? measuredAt,
      channels: [ch1, ch2, ch3, ch4],
    });

    const messageId = crypto
      .createHash("sha256")
      .update(uniqueData)
      .digest("hex")
      .slice(0, 32);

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

    // Simpan satu payload sebagai satu baris.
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

    console.log("MFC HISTORY RESULT:", {
      messageId,
      measuredAt,
      saved: result.affectedRows === 1,
    });

    return res.status(200).json({
      success: true,
      message:
        result.affectedRows === 1
          ? "4-channel data successfully saved to mfc_history"
          : "Duplicate data ignored",
      message_id: messageId,
      measured_at: measuredAt,
      saved: result.affectedRows === 1,
    });

  } catch (error) {
    console.error("MFC INGEST ERROR:", error);

    return res.status(500).json({
      success: false,
      message: "Failed to save data",
      error: error.message,
    });

  } finally {
    if (connection) {
      await connection.end();
    }
  }
}
